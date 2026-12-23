use muxwing_core::{protocol::responses::*, providers::AdapterError};

/// One native Part is one public item, so signed Part boundaries survive replay.
pub(super) fn item(
    output_index: usize,
    item: &ResponseOutputItem,
) -> Result<Vec<ResponseEventKind>, AdapterError> {
    let mut added = item.clone();
    let mut events = Vec::new();
    match &mut added {
        ResponseOutputItem::Message(message) => {
            message.status = ResponseItemStatus::InProgress;
            message.content.clear();
        }
        ResponseOutputItem::FunctionCall(call) => {
            call.status = Some(ResponseItemStatus::InProgress);
            call.arguments.clear();
        }
        ResponseOutputItem::Reasoning(reasoning) => {
            reasoning.status = Some(ResponseItemStatus::InProgress);
            reasoning.encrypted_content = None;
            reasoning.summary.clear();
            if let Some(content) = &mut reasoning.content {
                for part in content {
                    let ResponseReasoningText::ReasoningText { text } = part;
                    text.clear();
                }
            }
        }
    }
    events.push(ResponseEventKind::OutputItemAdded {
        output_index,
        item: added,
    });
    match item {
        ResponseOutputItem::Message(message) => {
            for (content_index, part) in message.content.iter().enumerate() {
                let ResponseOutputContent::OutputText { text, .. } = part;
                events.push(ResponseEventKind::ContentPartAdded {
                    item_id: message.id.clone(),
                    output_index,
                    content_index,
                    part: ResponseOutputContent::OutputText {
                        text: String::new(),
                        annotations: Vec::new(),
                        logprobs: Vec::new(),
                    },
                });
                events.push(ResponseEventKind::OutputTextDelta {
                    item_id: message.id.clone(),
                    output_index,
                    content_index,
                    delta: text.clone(),
                    logprobs: Vec::new(),
                });
                events.push(ResponseEventKind::OutputTextDone {
                    item_id: message.id.clone(),
                    output_index,
                    content_index,
                    text: text.clone(),
                    logprobs: Vec::new(),
                });
                events.push(ResponseEventKind::ContentPartDone {
                    item_id: message.id.clone(),
                    output_index,
                    content_index,
                    part: part.clone(),
                });
            }
        }
        ResponseOutputItem::FunctionCall(call) => {
            let item_id = call.id.as_ref().ok_or(AdapterError::InvalidResponse)?;
            events.push(ResponseEventKind::FunctionCallArgumentsDelta {
                item_id: item_id.clone(),
                output_index,
                delta: call.arguments.clone(),
            });
            events.push(ResponseEventKind::FunctionCallArgumentsDone {
                item_id: item_id.clone(),
                output_index,
                arguments: call.arguments.clone(),
            });
        }
        ResponseOutputItem::Reasoning(reasoning) => {
            if let Some(content) = &reasoning.content {
                for (content_index, part) in content.iter().enumerate() {
                    let ResponseReasoningText::ReasoningText { text } = part;
                    events.push(ResponseEventKind::ReasoningTextDelta {
                        item_id: reasoning.id.clone(),
                        output_index,
                        content_index,
                        delta: text.clone(),
                    });
                    events.push(ResponseEventKind::ReasoningTextDone {
                        item_id: reasoning.id.clone(),
                        output_index,
                        content_index,
                        text: text.clone(),
                    });
                }
            }
        }
    }
    events.push(ResponseEventKind::OutputItemDone {
        output_index,
        item: item.clone(),
    });
    Ok(events)
}
