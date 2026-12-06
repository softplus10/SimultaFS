//! Object storage backends and provider-neutral `ObjectStore` abstraction.
mod metadata_cache;
pub mod namespace;
pub mod s3;

use s3::{Connection, ConnectionError, ObjectPage, PutResult, StoredObject};
use std::{future::Future, pin::Pin, sync::Arc};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Provider-neutral conditional object store used by `volume`.
pub trait ObjectStore: Send + Sync {
    fn namespace_store(&self) -> Option<namespace::NamespaceStore> {
        None
    }
    fn is_transaction_view(&self) -> bool {
        false
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>>;

    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        self.get(key, limit)
    }

    /// Read one complete independently authenticated record from an immutable pack.
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>>;

    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>>;

    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        self.put(key, bytes, expected)
    }

    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>>;

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>>;

    fn delete_checked<'a>(
        &'a self,
        key: &'a str,
        etag: &'a str,
    ) -> BoxFuture<'a, Result<(), ConnectionError>>;

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>>;
}

impl ObjectStore for Connection {
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get(self, key, limit))
    }

    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get_data(self, key, limit))
    }

    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get_data_range(self, key, offset, len))
    }
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(Connection::put(self, key, bytes, expected))
    }

    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(Connection::put_data(self, key, bytes, expected))
    }

    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>> {
        Box::pin(Connection::head_etag(self, key))
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>> {
        Box::pin(Connection::delete(self, key))
    }

    fn delete_checked<'a>(
        &'a self,
        key: &'a str,
        etag: &'a str,
    ) -> BoxFuture<'a, Result<(), ConnectionError>> {
        Box::pin(Connection::delete_checked(self, key, etag))
    }

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>> {
        Box::pin(Connection::list_page(self, prefix, continuation))
    }
}

impl From<Connection> for Arc<dyn ObjectStore> {
    fn from(connection: Connection) -> Self {
        Arc::new(connection)
    }
}

#[cfg(test)]
mod namespace_tests;
