use muxwing_core::protocol::sse::{DecodeError, SseEvent, StreamDecoder};

pub struct SseDecoder {
    limit: usize,
    size: usize,
    line: Vec<u8>,
    event: SseEvent,
    has_data: bool,
    first_line: bool,
    skip_lf: bool,
}

impl SseDecoder {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            size: 0,
            line: Vec::new(),
            event: SseEvent::default(),
            has_data: false,
            first_line: true,
            skip_lf: false,
        }
    }

    fn end_line(&mut self, events: &mut Vec<SseEvent>) -> Result<(), DecodeError> {
        let mut line = std::str::from_utf8(&self.line).map_err(|_| DecodeError::InvalidUtf8)?;
        if self.first_line {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
            self.first_line = false;
        }
        if line.is_empty() {
            if self.has_data {
                // Each data field adds one LF; the last one is removed on dispatch.
                self.event.data.pop();
                events.push(std::mem::take(&mut self.event));
            } else {
                self.event = SseEvent::default();
            }
            self.has_data = false;
            self.size = 0;
        } else if !line.starts_with(':') {
            let (field, value) = line.split_once(':').unwrap_or((line, ""));
            let value = value.strip_prefix(' ').unwrap_or(value);
            match field {
                "data" => {
                    self.has_data = true;
                    self.event.data.push_str(value);
                    self.event.data.push('\n');
                }
                "event" => self.event.event = Some(value.to_owned()),
                "id" if !value.contains('\0') => self.event.id = Some(value.to_owned()),
                _ => {}
            }
        }
        self.line.clear();
        Ok(())
    }
}

impl StreamDecoder for SseDecoder {
    fn feed(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, DecodeError> {
        let mut events = Vec::new();
        for &byte in chunk {
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            self.size += 1;
            if self.size > self.limit {
                return Err(DecodeError::TooLarge);
            }
            match byte {
                b'\r' => {
                    self.end_line(&mut events)?;
                    self.skip_lf = true;
                }
                b'\n' => self.end_line(&mut events)?,
                _ => self.line.push(byte),
            }
        }
        Ok(events)
    }

    fn finish(&mut self) -> Result<(), DecodeError> {
        if self.has_data || (!self.line.is_empty() && !self.line.starts_with(b":")) {
            return Err(DecodeError::Truncated);
        }
        Ok(())
    }
}
