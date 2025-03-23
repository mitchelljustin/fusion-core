use sqlite::State;
use std::collections::HashMap;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::string::ToString;
use std::time::Duration;

uniffi::setup_scaffolding!();

static mut LOGGER: Option<Box<dyn Logger>> = None;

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
    #[error("Chunk store not initialized")]
    ChunkStoreNotInitialized,
    #[error("Mutex error")]
    Mutex,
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
        Error::JsonDecode(error.to_string())
    }
}

pub trait HasId {
    fn id(&self) -> i64;
}

pub struct SimpleItemStore<T> {
    connection: sqlite::ConnectionThreadSafe,
    endpoint: String,
    _phantom: PhantomData<T>,
}

#[derive(Debug, uniffi::Record, serde::Deserialize, serde::Serialize)]
pub struct DocumentChunk {
    id: i64,
    internal_id: String,
    data: String,
    password: Option<String>,
    is_encrypted: bool,
    chunk_type: String,
}

impl HasId for DocumentChunk {
    fn id(&self) -> i64 {
        self.id
    }
}

#[derive(uniffi::Object)]
pub struct ChunkStore {
    pub store: SimpleItemStore<DocumentChunk>,
}

#[uniffi::export(async_runtime = "tokio")]
pub async fn swag() {
    console_log!("BEFORE");
    tokio::time::sleep(Duration::from_millis(2000)).await;
    console_log!("AFTER");
}

#[uniffi::export(async_runtime = "tokio")]
impl ChunkStore {
    #[uniffi::constructor]
    pub fn new(db_path: &str, endpoint: String) -> Result<Self, Error> {
        let store = SimpleItemStore::new(db_path, endpoint)?;
        Ok(Self { store })
    }

    pub async fn load_by_ids(&self, ids: Vec<i64>) -> Result<HashMap<i64, DocumentChunk>, Error> {
        self.store.load_by_ids(ids).await
    }
    pub async fn load_from_server(
        &self,
        ids: Vec<i64>,
    ) -> Result<HashMap<i64, DocumentChunk>, Error> {
        Ok(self
            .store
            .load_from_server(ids)
            .await?
            .into_iter()
            .map(|item| (item.id, item))
            .collect())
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

    pub async fn load_from_server(&self, ids: Vec<i64>) -> Result<Vec<T>, Error> {
        let ids_query_string = ids
            .into_iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(",");
        console_log!("requesting {ids_query_string}");
        let response = reqwest::Client::new()
            .get(&self.endpoint)
            .query(&[("ids", ids_query_string)])
            .send();
        console_log!("prepared future");
        let response = response.await;
        console_log!("response awaited");
        let response = response?;
        console_log!("server response: {}", response.status());
        let items_from_server: Vec<T> = response.json().await?;
        console_log!("items from server: {items_from_server:?}");
        Ok(items_from_server)
    }

    pub async fn load_by_ids(&self, ids: Vec<i64>) -> Result<HashMap<i64, T>, Error> {
        let placeholders = ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        console_log!("LOAD BY IDS: {ids:?}");
        let mut items = HashMap::<i64, T>::new();
        {
            let query = format!("SELECT * FROM items WHERE id IN ({placeholders})");
            console_log!("query: {query}");
            let mut statement = self.connection.prepare(query)?;
            for (index, &value) in ids.iter().enumerate() {
                statement.bind((index + 1, value))?;
                console_log!("bound {index} -> {value}");
            }
            console_log!("statement ready for action");
            while let Ok(State::Row) = statement.next() {
                let id = statement.read::<i64, _>("id")?;
                let item = statement.read::<String, _>("value")?;
                let item = serde_json::from_str(&item)?;
                items.insert(id, item);
            }
        }
        console_log!(
            "items from DB: {:?}",
            items.keys().cloned().collect::<Vec<i64>>()
        );
        let ids_missing = ids
            .iter()
            .cloned()
            .filter(|id| !items.contains_key(id))
            .collect();
        console_log!(
            "missing these IDs from DB: {ids_missing:?}, requesting {}",
            self.endpoint
        );
        let items_from_server = self.load_from_server(ids_missing).await?;
        let placeholders = items_from_server
            .iter()
            .map(|_| "(?,?)")
            .collect::<Vec<_>>()
            .join(",");
        let mut insert_statement = self
            .connection
            .prepare(format!("INSERT INTO items VALUES ({placeholders})"))?;
        for (i, item) in items_from_server.iter().enumerate() {
            let item_json = serde_json::to_string(item)?;
            insert_statement.bind((i * 2 + 1, item.id()))?;
            insert_statement.bind((i * 2 + 2, item_json.as_str()))?;
        }
        insert_statement.next()?;
        for item in items_from_server {
            items.insert(item.id(), item);
        }
        Ok(items)
    }
}
