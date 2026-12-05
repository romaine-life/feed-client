//! The Go package's tests of this part (schema_test.go), carried over, and the helpers'
//! answers as Go gave them.

use crate::*;
use gostrings::strconv::quote;
use gostrings::strings::to_upper;

// at-update reports its app execution aliases (AU-7) as registered and removed; an event
// the schema refused failed every PC's run (SHOWS-32).
#[test]
fn at_update_alias_events_are_valid() {
    for action in ["registered", "removed"] {
        let e = Event {
            schema: SCHEMA.into(),
            source: "at-update".into(),
            action: action.into(),
            subject: Subject {
                r#type: "app-aliases".into(),
                name: "shows".into(),
            },
            ..Event::default()
        };
        e.valid()
            .unwrap_or_else(|err| panic!("{action} app-aliases: {err}"));
        assert_eq!(e.subject_text(), "app aliases shows");
    }
}

// at-update reports the world's move (ATT-55): the world moved onto a new build, its
// environment pushed, and each role the move restarted.
#[test]
fn world_events_are_valid() {
    for (action, typ, name, want) in [
        ("moved", "world", "at", "world at"),
        ("updated", "world", "at", "world at"),
        ("restarted", "role", "tuner", "role tuner"),
    ] {
        let e = Event {
            schema: SCHEMA.into(),
            source: "at-update".into(),
            action: action.into(),
            subject: Subject {
                r#type: typ.into(),
                name: name.into(),
            },
            ..Event::default()
        };
        e.valid()
            .unwrap_or_else(|err| panic!("{action} {typ}: {err}"));
        assert_eq!(e.subject_text(), want);
    }
}

// What Go 1.26 answered for the same text.
#[test]
fn upper_and_quote_are_gos() {
    assert_eq!(
        to_upper("deployed-\u{df}\u{fb01}"),
        "DEPLOYED-\u{df}\u{fb01}"
    );
    assert_eq!(
        to_upper("\u{1f80}\u{1fb3}\u{1c6}"),
        "\u{1f88}\u{1fbc}\u{1c4}"
    );
    assert_eq!(quote("at.activity/v2"), r#""at.activity/v2""#);
}
