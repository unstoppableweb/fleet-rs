//! How the address of a repository is shown.

/// Hides what can hold a key in every `scheme://...` address in `text`: the
/// user info, the query and the fragment. An address ends at white space;
/// closing punctuation after it stays.
/// shortcut: only these parts are hidden; hide the whole address when a host needs it.
#[must_use]
pub fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for word in text.split_inclusive(char::is_whitespace) {
        let from = word.find("://").map_or(word.len(), |at| at + 3);
        let address = &word[from..];
        let authority = authority(address);
        // `user:pa/ss@host`: no port, so a password that was not encoded.
        let password = !authority.contains('@')
            && !authority.starts_with('[')
            && authority
                .split_once(':')
                .is_some_and(|(_, port)| port.contains(|c: char| !c.is_ascii_digit()));
        let cut = match address.find(['?', '#']) {
            _ if password => from,
            Some(at) => from + at + 1,
            None => word.len(),
        };
        let (shown, hidden) = word.split_at(cut);
        hide_user_info(shown, &mut out);
        let key = hidden.trim_end_matches(closes);
        out.push_str(if key.is_empty() { "" } else { "***" });
        out.push_str(&hidden[key.len()..]);
    }
    out
}

fn closes(c: char) -> bool {
    c.is_whitespace() || "'\"`:,.;)/".contains(c)
}

/// The user info and the host, without closing marks. A password can hold a quote mark.
fn authority(address: &str) -> &str {
    let end = address.find(['/', '?', '#']).unwrap_or(address.len());
    address[..end].trim_end_matches(closes)
}

fn hide_user_info(text: &str, out: &mut String) {
    let mut rest = text;
    while let Some(pos) = rest.find("://") {
        let (head, tail) = rest.split_at(pos + 3);
        out.push_str(head);
        let (authority, after) = tail.split_at(authority(tail).len());
        match authority.rfind('@') {
            Some(at) => {
                out.push_str("***@");
                out.push_str(&authority[at + 1..]);
            }
            None => out.push_str(authority),
        }
        rest = after;
    }
    out.push_str(rest);
}
