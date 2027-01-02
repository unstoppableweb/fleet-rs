use std::cell::RefCell;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

wit_bindgen::generate!({ world: "saved-extension", path: "../../../wit" });
export!(Checklist);

#[derive(Default, Deserialize, Serialize)]
struct Checklist {
    last_id: u32,
    open: Vec<(u32, String)>,
    done: Vec<String>,
}

thread_local! {
    static LIST: RefCell<Checklist> = RefCell::default();
}

fn visible(text: &str) -> impl Iterator<Item = char> {
    text.chars()
        .filter(|&ch| !matches!(ch, '\u{200b}'..='\u{200d}' | '\u{2060}' | '\u{feff}'))
}

fn valid(text: &str) -> bool {
    text.len() <= 500 && visible(text).any(|ch| !ch.is_whitespace()) && !text.chars().any(|ch| {
        ch.is_control() || matches!(ch, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    })
}

impl Guest for Checklist {
    fn call_tool(name: String, arguments_json: String) -> Result<String, String> {
        let Ok(Value::Object(args)) = serde_json::from_str(&arguments_json) else {
            return Err("Supply an object.".into());
        };
        LIST.with_borrow_mut(|list| {
            if name == "list" && args.is_empty() {
                let open: Vec<_> = list.open.iter().map(|(_, text)| text).collect();
                return Ok(json!({"open":open,"done":list.done}).to_string());
            }
            if name != "add" || args.len() != 1 {
                return Err("Use add with text or list without arguments.".into());
            }
            let text = args
                .get("text")
                .and_then(Value::as_str)
                .filter(|text| valid(text))
                .ok_or("Supply 1 to 500 bytes of plain text without control characters.")?;
            if list
                .open
                .iter()
                .any(|(_, item)| visible(item).eq(visible(text)))
            {
                return Ok("Already open.".into());
            }
            if list.open.len() == 100 {
                return Err("Finish an item first. The list has 100 open items.".into());
            }
            list.last_id = list.last_id.checked_add(1).ok_or("No item IDs remain.")?;
            list.open.push((list.last_id, text.to_owned()));
            invalidate();
            Ok("Added.".into())
        })
    }

    fn render(tab: String) -> Vec<PanelNode> {
        let mut nodes = Vec::new();
        if tab != "main" {
            return nodes;
        }
        let mut push = |parent, element| {
            let id = nodes.len() as u32;
            nodes.push(PanelNode {
                id,
                parent,
                key: None,
                element,
            });
            Some(id)
        };
        LIST.with_borrow(|list| {
            for (handle, text) in &list.open {
                let row = push(None, PanelElement::Box(Direction::Row));
                push(row, PanelElement::Text(text.clone()));
                push(
                    row,
                    PanelElement::Button(PanelButton {
                        label: "Done".into(),
                        handle: *handle,
                    }),
                );
            }
            for text in &list.done {
                push(None, PanelElement::Text(format!("Done: {text}")));
            }
        });
        nodes
    }

    fn on_event(tab: String, handle: u32) {
        LIST.with_borrow_mut(|list| {
            if tab == "main"
                && let Some(index) = list.open.iter().position(|(id, _)| *id == handle)
            {
                let (_, text) = list.open.remove(index);
                list.done.insert(0, text);
                list.done.truncate(20);
                invalidate();
            }
        });
    }

    fn restore(offset: u32, data: Vec<u8>, last: bool) -> bool {
        if offset != 0 || !last {
            return false;
        }
        let list = if data == b"[]" {
            Self::default()
        } else {
            let Ok((list, [])) = postcard::take_from_bytes::<Self>(&data) else {
                return false;
            };
            let mut previous = 0;
            if list.open.len() > 100
                || list.done.len() > 20
                || !list.open.iter().all(|(id, text)| {
                    let ordered = *id > previous && *id <= list.last_id;
                    previous = *id;
                    ordered && valid(text)
                })
                || !list.done.iter().all(|text| valid(text))
            {
                return false;
            }
            list
        };
        LIST.set(list);
        true
    }

    fn snapshot(offset: u32) -> (Vec<u8>, bool) {
        assert_eq!(offset, 0);
        LIST.with_borrow(|list| {
            let bytes = if list.last_id == 0 {
                b"[]".to_vec()
            } else {
                postcard::to_allocvec(list).unwrap_or_else(|_| unreachable!())
            };
            (bytes, true)
        })
    }
}
