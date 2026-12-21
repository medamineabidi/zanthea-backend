use std::cell::Cell;

thread_local! {
    static REQUEST_ID: Cell<Option<String>> = Cell::new(None);
}

pub fn set_request_id(id: impl Into<String>) {
    REQUEST_ID.with(|c| c.set(Some(id.into())))
}

pub fn request_id() -> String {
    REQUEST_ID.with(|c| c.take().unwrap_or_default())
}
