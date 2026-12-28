use std::{
    ffi::{c_char, c_int, c_void},
    ptr,
};

use rusqlite::{Connection, Error, Result, ffi::*};

pub(super) fn register(db: &Connection) -> Result<()> {
    // SAFETY: The live connection owns the statement and API. The pointer binding
    // only borrows `api` until the statement is finalized, before this call returns.
    unsafe {
        let mut stmt = ptr::null_mut();
        let mut api: *mut fts5_api = ptr::null_mut();
        check(sqlite3_prepare_v2(
            db.handle(),
            c"SELECT fts5(?1)".as_ptr(),
            -1,
            &mut stmt,
            ptr::null_mut(),
        ))?;
        let bound = sqlite3_bind_pointer(
            stmt,
            1,
            ptr::from_mut(&mut api).cast(),
            c"fts5_api_ptr".as_ptr(),
            None,
        );
        let step = if bound == SQLITE_OK {
            sqlite3_step(stmt)
        } else {
            bound
        };
        let finalized = sqlite3_finalize(stmt);
        match step {
            SQLITE_ROW => check(finalized)?,
            SQLITE_OK | SQLITE_DONE => check(SQLITE_ERROR)?,
            code => check(code)?,
        }
        let create = api
            .as_ref()
            .and_then(|api| api.xCreateFunction)
            .ok_or_else(|| Error::SqliteFailure(rusqlite::ffi::Error::new(SQLITE_ERROR), None))?;
        check(create(
            api,
            c"luggage_first_match".as_ptr(),
            ptr::null_mut(),
            Some(first_match),
            None,
        ))
    }
}

fn check(code: c_int) -> Result<()> {
    if code == SQLITE_OK {
        Ok(())
    } else {
        Err(Error::SqliteFailure(rusqlite::ffi::Error::new(code), None))
    }
}

unsafe extern "C" fn first_match(
    api: *const Fts5ExtensionApi,
    fts: *mut Fts5Context,
    result: *mut sqlite3_context,
    _: c_int,
    _: *mut *mut sqlite3_value,
) {
    // SAFETY: FTS5 lends the API and contexts for this callback. It owns the text
    // until the cursor moves. The tokenizer uses the stack state synchronously.
    unsafe {
        match find_offset(api, fts) {
            Ok(offset) => sqlite3_result_int(result, offset),
            Err(code) => sqlite3_result_error_code(result, code),
        }
    }
}

unsafe fn find_offset(
    api: *const Fts5ExtensionApi,
    fts: *mut Fts5Context,
) -> std::result::Result<c_int, c_int> {
    // SAFETY: Called only during the FTS5 callback with its live API and cursor.
    // All out-parameters are initialized and all borrowed data stays in this call.
    unsafe {
        let api = api.as_ref().ok_or(SQLITE_ERROR)?;
        let phrase_count = api.xPhraseCount.ok_or(SQLITE_ERROR)?;
        let phrase_first = api.xPhraseFirst.ok_or(SQLITE_ERROR)?;
        let column_text = api.xColumnText.ok_or(SQLITE_ERROR)?;
        let tokenize = api.xTokenize.ok_or(SQLITE_ERROR)?;
        let mut first = None::<c_int>;
        for phrase in 0..phrase_count(fts) {
            let mut iter = Fts5PhraseIter {
                a: ptr::null(),
                b: ptr::null(),
            };
            let (mut column, mut offset) = (-1, -1);
            let code = phrase_first(fts, phrase, &mut iter, &mut column, &mut offset);
            if code != SQLITE_OK {
                return Err(code);
            }
            if column == 0 && offset >= 0 {
                first = Some(first.map_or(offset, |prev| prev.min(offset)));
                if offset == 0 {
                    break;
                }
            }
        }
        let mut state = Tokens {
            remaining: first.ok_or(SQLITE_CORRUPT)?,
            start: None,
        };
        let (mut text, mut len) = (ptr::null(), 0);
        let code = column_text(fts, 0, &mut text, &mut len);
        if code != SQLITE_OK {
            return Err(code);
        }
        if text.is_null() || len <= 0 {
            return Err(SQLITE_CORRUPT);
        }
        let code = tokenize(
            fts,
            text,
            len,
            ptr::from_mut(&mut state).cast(),
            Some(token),
        );
        if code != SQLITE_OK {
            return Err(code);
        }
        state
            .start
            .filter(|start| (0..len).contains(start))
            .ok_or(SQLITE_CORRUPT)
    }
}

struct Tokens {
    remaining: c_int,
    start: Option<c_int>,
}

unsafe extern "C" fn token(
    state: *mut c_void,
    flags: c_int,
    _: *const c_char,
    _: c_int,
    start: c_int,
    _: c_int,
) -> c_int {
    // SAFETY: xTokenize calls this synchronously with our exclusive Tokens pointer.
    let state = unsafe { &mut *state.cast::<Tokens>() };
    if flags & FTS5_TOKEN_COLOCATED != 0 {
        return SQLITE_OK;
    }
    if state.remaining == 0 {
        state.start = Some(start);
        return SQLITE_DONE;
    }
    state.remaining -= 1;
    SQLITE_OK
}
