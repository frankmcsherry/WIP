//! What a name is: a letter or `_`, then letters, digits, marks and `_`, as Unicode's XID classes
//! say (UAX #31). A name is kept in NFC, so the ways to write one `é` are one name; case matters,
//! and nothing else is folded together. `_` alone is not a name, but a wildcard or a hole.
//!
//! A host that has names of its own should read them with [`ident`], so that it agrees with corgi.

use std::borrow::Cow;
use unicode_normalization::UnicodeNormalization;

/// The name `text` starts with, in NFC, and the text after it. `text` as a whole is a name when
/// nothing is left over.
pub fn ident(text: &str) -> Option<(Cow<'_, str>, &str)> {
    if !text.starts_with(|c| c == '_' || (unicode_ident::is_xid_start(c) && !invisible(c))) { return None; }
    let (name, rest) = text.split_at(text.find(|c| !continues(c)).unwrap_or(text.len()));
    if name == "_" { return None; }
    Some((if name.is_ascii() { name.into() } else { name.nfc().collect::<String>().into() }, rest))
}

/// `text` as a name, in NFC, if all of it is one.
pub(super) fn whole(text: &str) -> Option<Cow<'_, str>> {
    ident(text).filter(|(_, rest)| rest.is_empty()).map(|(name, _)| name)
}

/// whether `c` may follow a name's first character (`_` is among the XID ones).
pub(super) fn continues(c: char) -> bool {
    unicode_ident::is_xid_continue(c) && (c.is_ascii() || !invisible(c))
}

/// The XID characters that Unicode asks a reader not to show (Default_Ignorable_Code_Point): fillers,
/// joiners and variation selectors. NFC keeps them, so names that look the same would differ.
fn invisible(c: char) -> bool {
    matches!(c, '\u{34f}' | '\u{115f}'..='\u{1160}' | '\u{17b4}'..='\u{17b5}' | '\u{180b}'..='\u{180d}' | '\u{180f}'
        | '\u{200c}'..='\u{200d}' | '\u{3164}' | '\u{fe00}'..='\u{fe0f}' | '\u{ffa0}' | '\u{e0100}'..='\u{e01ef}')
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The NFC form of a name is itself a name, and in NFC. One character at a time, first and later.
    #[test]
    fn nfc_of_a_name_is_a_name() {
        for c in '\0'..=char::MAX {
            for text in [format!("{c}"), format!("a{c}")] {
                let Some(name) = whole(&text) else { continue };
                assert_eq!(whole(&name).as_ref(), Some(&name), "{text:?}");
            }
        }
    }

    #[test]
    fn a_name_ends_where_it_ends() {
        let read = |text| ident(text).map(|(name, rest)| (name.into_owned(), rest));
        let is = |name: &str, rest| Some((name.to_string(), rest));
        assert_eq!(read("x1 y"), is("x1", " y"));
        assert_eq!(read("e\u{301}t\u{e9}.0"), is("\u{e9}t\u{e9}", ".0"));
        assert_eq!(read("数量,単価"), is("数量", ",単価"));
        assert_eq!(read("x₂"), is("x", "₂"));
        assert_eq!(read("x\u{fe0f}"), is("x", "\u{fe0f}"));
        assert_eq!((read("__"), read("_1"), read("_é")), (is("__", ""), is("_1", ""), is("_é", "")));
        for text in ["", "_", "_ x", "1x", "１", " x", "\u{301}x", "\u{3164}", "∂x"] { assert_eq!(read(text), None, "{text:?}"); }
    }
}
