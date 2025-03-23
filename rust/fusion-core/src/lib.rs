use base64::prelude::BASE64_STANDARD;
use base64::Engine;
use std::collections::HashMap;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::string::ToString;

uniffi::setup_scaffolding!();

static mut LOGGER: Option<Box<dyn Logger>> = None;

static mut MOBILE_SESSION_TOKEN: Option<String> = None;

#[uniffi::export(callback_interface)]
pub trait Logger {
    fn log(&self, message: String);
}

#[uniffi::export]
pub fn set_logger(logger: Box<dyn Logger>) {
    unsafe {
        LOGGER.replace(logger);
    }
}

#[uniffi::export]
pub fn set_mobile_session_token(token: String) {
    unsafe {
        MOBILE_SESSION_TOKEN.replace(token);
    }
}

fn get_mobile_session_token() -> Result<&'static str, Error> {
    unsafe {
        match MOBILE_SESSION_TOKEN.as_ref() {
            None => Err(Error::NoMobileSessionToken),
            Some(token) => Ok(token.as_str()),
        }
    }
}

fn console_log(message: String) {
    let logger_ref = unsafe { LOGGER.as_ref() };
    let Some(logger) = logger_ref else {
        return;
    };
    logger.log(message);
}

macro_rules! console_log {
    ($($arg:tt)*) => {
        console_log(format!($($arg)+))
    };
}

#[derive(thiserror::Error, uniffi::Error, Debug)]
pub enum Error {
    #[error("Sqlite error: {0}")]
    SqliteError(String),
    #[error("HTTP request error: {0}")]
    HttpRequest(String),
    #[error("JSON decode error: {0}")]
    JsonDecode(String),
    #[error("Base64 decode error: {0}")]
    Base64Decode(String),
    #[error("no mobile session token")]
    NoMobileSessionToken,
    #[error("missing data: {0}")]
    MissingData(String),
}

impl From<sqlite::Error> for Error {
    fn from(error: sqlite::Error) -> Self {
        Self::SqliteError(error.to_string())
    }
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::HttpRequest(error.to_string())
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::JsonDecode(error.to_string())
    }
}
impl From<base64::DecodeError> for Error {
    fn from(error: base64::DecodeError) -> Self {
        Self::Base64Decode(error.to_string())
    }
}

pub trait StoreItem: serde::de::DeserializeOwned + serde::ser::Serialize + Debug {
    fn id(&self) -> &str;
    fn data(&self) -> Option<&[u8]>;
    fn take_data_base64(&mut self) -> Option<String>;
    fn set_data(&mut self, data: Vec<u8>);
}

pub struct SimpleItemStore<T> {
    connection: sqlite::ConnectionThreadSafe,
    endpoint: String,
    _phantom: PhantomData<T>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct StoreLoadResponseMetaPage {
    limit: i32,
    next_cursor: String,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct StoreLoadResponseMeta {
    page: StoreLoadResponseMetaPage,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct StoreLoadResponse<T: Debug> {
    data: Vec<T>,
    meta: StoreLoadResponseMeta,
}

#[derive(Debug, uniffi::Record, serde::Deserialize, serde::Serialize)]
pub struct DocumentChunk {
    id: String,
    internal_id: String,
    #[serde(rename(deserialize = "data"))]
    #[serde(skip_serializing)]
    data_base64: Option<String>,
    #[serde(skip)]
    data: Option<Vec<u8>>,
    password: Option<String>,
    is_encrypted: bool,
    filename: String,
    html_child_node_count: Option<i32>,
    word_count: Option<i32>,
    r#type: String,
}

impl StoreItem for DocumentChunk {
    fn id(&self) -> &str {
        &self.id
    }

    fn data(&self) -> Option<&[u8]> {
        self.data.as_deref()
    }

    fn take_data_base64(&mut self) -> Option<String> {
        self.data_base64.take()
    }

    fn set_data(&mut self, data: Vec<u8>) {
        self.data = Some(data);
    }
}

#[derive(uniffi::Object)]
pub struct ChunkStore {
    pub store: SimpleItemStore<DocumentChunk>,
}

#[uniffi::export(async_runtime = "tokio")]
impl ChunkStore {
    #[uniffi::constructor]
    pub fn new(db_path: &str, endpoint: String) -> Result<Self, Error> {
        let store = SimpleItemStore::new(db_path, endpoint)?;
        Ok(Self { store })
    }

    pub async fn load_by_ids(
        &self,
        ids: Vec<String>,
        should_bypass_cache: bool,
    ) -> Result<HashMap<String, DocumentChunk>, Error> {
        self.store.load_by_ids(ids, should_bypass_cache).await
    }
}

impl<T: StoreItem> SimpleItemStore<T> {
    pub fn new(db_path: &str, endpoint: String) -> Result<Self, Error> {
        let connection = sqlite::Connection::open_thread_safe(db_path)?;
        connection.execute(
            r#"
            BEGIN;
            CREATE TABLE IF NOT EXISTS items (
                id TEXT PRIMARY KEY,
                value JSON,
                data BLOB NULL
            );
            COMMIT;
        "#,
        )?;
        console_log!("INIT");
        Ok(Self {
            connection,
            endpoint,
            _phantom: PhantomData,
        })
    }

    pub async fn load_from_server(&self, ids: Vec<String>) -> Result<Vec<T>, Error> {
        let ids_query_string = ids.join(",");
        let response = reqwest::Client::new()
            .get(&self.endpoint)
            .query(&[("filter[id]", ids_query_string)])
            .header("MOBILESESSION", get_mobile_session_token()?)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .send()
            .await?;
        let response_text = response.text().await?;
        let response_body: StoreLoadResponse<T> = serde_json::from_str(&response_text)?;
        Ok(response_body.data)
    }

    pub fn load_from_db(&self, ids: &[String]) -> Result<Vec<T>, Error> {
        let placeholders = ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let query = format!("SELECT value, data FROM items WHERE id IN ({placeholders})");
        let mut statement = self.connection.prepare(query)?;
        for (index, id) in ids.iter().enumerate() {
            statement.bind((index + 1, id.as_str()))?;
        }
        let mut items = Vec::new();
        for row in statement.into_iter() {
            let mut row = row?;
            let mut item: T = serde_json::from_str(row.read("value"))?;
            let sqlite::Value::Binary(data) = row.take("data") else {
                return Err(Error::MissingData("load from DB".to_owned()));
            };
            item.set_data(data);
            items.push(item);
        }
        Ok(items)
    }

    pub async fn load_by_ids(
        &self,
        ids: Vec<String>,
        should_bypass_cache: bool,
    ) -> Result<HashMap<String, T>, Error> {
        console_log!("LOAD BY IDS: {ids:?}");
        let mut items = HashMap::<String, T>::new();
        if !should_bypass_cache {
            let items_from_db = self.load_from_db(&ids)?;
            for item in items_from_db {
                items.insert(item.id().to_owned(), item);
            }
            console_log!(
                "items from db: {:?}",
                items.keys().cloned().collect::<Vec<String>>()
            );
        }
        let ids_missing: Vec<String> = ids
            .iter()
            .filter(|id| !items.contains_key(id.as_str()))
            .cloned()
            .collect();
        if !ids_missing.is_empty() {
            console_log!("missing these IDs from DB, loading from server: {ids_missing:?}");
            let items_from_server = self.load_from_server_and_upsert(ids_missing).await?;
            for item in items_from_server {
                items.insert(item.id().to_owned(), item);
            }
        }
        console_log!(
            "returning items: {:?}",
            items.keys().cloned().collect::<Vec<String>>()
        );
        Ok(items)
    }

    async fn load_from_server_and_upsert(&self, ids: Vec<String>) -> Result<Vec<T>, Error> {
        let mut items_from_server = self.load_from_server(ids).await?;
        for item in &mut items_from_server {
            let Some(data_base64) = item.take_data_base64() else {
                return Err(Error::MissingData("load from server".to_owned()));
            };
            let data = BASE64_STANDARD.decode(data_base64)?;
            item.set_data(data);
        }
        self.upsert_into_cache(&items_from_server)?;
        Ok(items_from_server)
    }

    fn upsert_into_cache(&self, items: &[T]) -> Result<(), Error> {
        let placeholders = items
            .iter()
            .map(|_| "(?,?,?)")
            .collect::<Vec<_>>()
            .join(",");
        let insert_query = format!(
            r#"
            INSERT INTO items VALUES {placeholders}
            ON CONFLICT DO UPDATE SET value=excluded.value, data=excluded.data
            "#
        );
        let mut upsert_statement = self.connection.prepare(insert_query)?;
        for (i, item) in items.iter().enumerate() {
            upsert_statement.bind((i * 3 + 1, item.id()))?;
            let item_json = serde_json::to_string(item)?;
            upsert_statement.bind((i * 3 + 2, item_json.as_str()))?;
            let Some(data) = item.data() else {
                return Err(Error::MissingData("insert into DB".to_owned()));
            };
            upsert_statement.bind((i * 3 + 3, data))?;
        }
        upsert_statement.next()?;
        Ok(())
    }
}
