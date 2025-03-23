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
    #[error("no mobile session token")]
    NoMobileSessionToken,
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

pub trait HasId {
    fn id(&self) -> i32;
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
    data: String,
    password: Option<String>,
    is_encrypted: bool,
    filename: String,
    html_child_node_count: Option<i32>,
    word_count: Option<i32>,
    r#type: String,
}

impl HasId for DocumentChunk {
    fn id(&self) -> i32 {
        self.id.parse().unwrap_or(0)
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
        ids: Vec<i32>,
        should_bypass_cache: bool,
    ) -> Result<HashMap<i32, DocumentChunk>, Error> {
        self.store.load_by_ids(ids, should_bypass_cache).await
    }
}

impl<T> SimpleItemStore<T>
where
    T: serde::de::DeserializeOwned + serde::ser::Serialize + HasId + Debug,
{
    pub fn new(db_path: &str, endpoint: String) -> Result<Self, Error> {
        let connection = sqlite::Connection::open_thread_safe(db_path)?;
        connection.execute(
            r#"
            BEGIN;
            CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, value TEXT);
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

    pub async fn load_from_server(&self, ids: Vec<i32>) -> Result<Vec<T>, Error> {
        let ids_query_string = ids
            .into_iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(",");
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

    pub async fn load_by_ids(
        &self,
        ids: Vec<i32>,
        should_bypass_cache: bool,
    ) -> Result<HashMap<i32, T>, Error> {
        console_log!("LOAD BY IDS: {ids:?}");
        let placeholders = ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let mut items = HashMap::<i32, T>::new();
        if !should_bypass_cache {
            let query = format!("SELECT * FROM items WHERE id IN ({placeholders})");
            let mut statement = self.connection.prepare(query)?;
            for (index, &value) in ids.iter().enumerate() {
                statement.bind((index + 1, value as i64))?;
            }
            for row in statement.into_iter() {
                let row = row?;
                let id = row.read::<i64, _>("id");
                let item = row.read::<&str, _>("value");
                let item = serde_json::from_str(item)?;
                items.insert(id as i32, item);
            }
            console_log!(
                "items from cache: {:?}",
                items.keys().cloned().collect::<Vec<i32>>()
            );
        }
        let ids_missing: Vec<i32> = ids
            .iter()
            .cloned()
            .filter(|id| !items.contains_key(id))
            .collect();
        if !ids_missing.is_empty() {
            console_log!("missing these IDs from DB, loading from server: {ids_missing:?}");
            let items_from_server = self.load_from_server_and_upsert(ids_missing).await?;
            for item in items_from_server {
                items.insert(item.id(), item);
            }
        }
        console_log!(
            "returning items: {:?}",
            items.keys().cloned().collect::<Vec<i32>>()
        );
        Ok(items)
    }

    async fn load_from_server_and_upsert(&self, ids: Vec<i32>) -> Result<Vec<T>, Error> {
        let items_from_server = self.load_from_server(ids).await?;
        self.upsert_into_cache(&items_from_server)?;
        Ok(items_from_server)
    }

    fn upsert_into_cache(&self, items: &[T]) -> Result<(), Error> {
        let placeholders = items.iter().map(|_| "(?,?)").collect::<Vec<_>>().join(",");
        let insert_query = format!(
            r#"
            INSERT INTO items VALUES {placeholders}
            ON CONFLICT DO UPDATE SET value=excluded.value
            "#
        );
        let mut upsert_statement = self.connection.prepare(insert_query)?;
        for (i, item) in items.iter().enumerate() {
            upsert_statement.bind((i * 2 + 1, item.id() as i64))?;
            let item_json = serde_json::to_string(item)?;
            upsert_statement.bind((i * 2 + 2, item_json.as_str()))?;
        }
        upsert_statement.next()?;
        Ok(())
    }
}
