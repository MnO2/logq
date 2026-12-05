//! Tokenizes log lines into field byte ranges (quoted, bracketed and plain fields) with memchr,
//! for the batch scans of the fixed formats.

/// Tokenize a single line into field byte ranges (start, end).
/// Mirrors the existing LogTokenizer but works on &[u8] and returns
/// byte offsets instead of string slices. Uses memchr for SIMD-accelerated
/// delimiter scanning.
#[cfg(test)]
pub(crate) fn tokenize_line(line: &[u8]) -> Vec<(usize, usize)> {
    let mut fields = Vec::with_capacity(20);
    let mut pos = 0;
    let len = line.len();

    while pos < len {
        // Skip whitespace
        while pos < len && line[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= len {
            break;
        }

        match line[pos] {
            b'"' => {
                let start = pos;
                pos += 1;
                if let Some(offset) = memchr::memchr(b'"', &line[pos..]) {
                    pos += offset + 1;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
            b'\'' => {
                let start = pos;
                pos += 1;
                if let Some(offset) = memchr::memchr(b'\'', &line[pos..]) {
                    pos += offset + 1;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
            b'[' => {
                let start = pos;
                pos += 1;
                if let Some(offset) = memchr::memchr(b']', &line[pos..]) {
                    pos += offset + 1;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
            _ => {
                let start = pos;
                // SIMD scan for next delimiter (space, tab, or quote start)
                if let Some(offset) = memchr::memchr3(b' ', b'\t', b'"', &line[pos..]) {
                    pos += offset;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
        }
    }

    fields
}

/// Tokenize a single line into field byte ranges, reusing an existing Vec
/// to avoid per-line allocation. Clears `fields` before pushing.
pub(crate) fn tokenize_line_into(line: &[u8], fields: &mut Vec<(usize, usize)>) {
    fields.clear();
    let mut pos = 0;
    let len = line.len();

    while pos < len {
        // Skip whitespace
        while pos < len && line[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= len {
            break;
        }

        match line[pos] {
            b'"' => {
                let start = pos;
                pos += 1;
                if let Some(offset) = memchr::memchr(b'"', &line[pos..]) {
                    pos += offset + 1;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
            b'\'' => {
                let start = pos;
                pos += 1;
                if let Some(offset) = memchr::memchr(b'\'', &line[pos..]) {
                    pos += offset + 1;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
            b'[' => {
                let start = pos;
                pos += 1;
                if let Some(offset) = memchr::memchr(b']', &line[pos..]) {
                    pos += offset + 1;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
            _ => {
                let start = pos;
                if let Some(offset) = memchr::memchr3(b' ', b'\t', b'"', &line[pos..]) {
                    pos += offset;
                } else {
                    pos = len;
                }
                fields.push((start, pos));
            }
        }
    }
}

/// Tokenize a line exactly as the row reader's `LogTokenizer` does, up to `max_fields`
/// tokens: quoted, apostrophe-quoted and bracketed tokens keep their delimiters, and a plain
/// token ends at a space, tab, CR, LF, quote, apostrophe or either bracket. A plain token
/// that starts at `]` is empty and does not advance, so every later token of the line is
/// empty as well; `max_fields` bounds that, as the reader's field count does.
pub(crate) fn tokenize_line_row_compatible_into(line: &[u8], max_fields: usize, fields: &mut Vec<(usize, usize)>) {
    fields.clear();
    let mut pos = 0;
    let len = line.len();
    while fields.len() < max_fields {
        while pos < len && line[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= len {
            break;
        }
        let start = pos;
        let closing = match line[pos] {
            b'"' => Some(b'"'),
            b'\'' => Some(b'\''),
            b'[' => Some(b']'),
            _ => None,
        };
        match closing {
            Some(closing) => {
                pos += 1;
                pos = memchr::memchr(closing, &line[pos..]).map_or(len, |offset| pos + offset + 1);
            }
            None => {
                while pos < len && !matches!(line[pos], b' ' | b'\t' | b'\n' | b'\r' | b'"' | b'\'' | b'[' | b']') {
                    pos += 1;
                }
            }
        }
        fields.push((start, pos));
    }
}

/// Tokenize a batch of lines, returning field byte ranges for each line.
#[cfg(test)]
pub(crate) fn tokenize_batch_lines(lines: &[Vec<u8>]) -> Vec<Vec<(usize, usize)>> {
    lines.iter().map(|line| tokenize_line(line)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tokenize_line_simple() {
        let line = b"2024-01-01 hello world";
        let fields = tokenize_line(line);
        assert_eq!(fields.len(), 3);
        assert_eq!(&line[fields[0].0..fields[0].1], b"2024-01-01");
        assert_eq!(&line[fields[1].0..fields[1].1], b"hello");
        assert_eq!(&line[fields[2].0..fields[2].1], b"world");
    }

    #[test]
    fn test_tokenize_line_quoted() {
        let line = b"hello \"quoted string\" world";
        let fields = tokenize_line(line);
        assert_eq!(fields.len(), 3);
        assert_eq!(&line[fields[1].0..fields[1].1], b"\"quoted string\"");
    }

    #[test]
    fn test_tokenize_line_bracket() {
        let line = b"hello [bracketed] world";
        let fields = tokenize_line(line);
        assert_eq!(fields.len(), 3);
        assert_eq!(&line[fields[1].0..fields[1].1], b"[bracketed]");
    }

    #[test]
    fn test_tokenize_batch() {
        let lines: Vec<Vec<u8>> = vec![b"a b c".to_vec(), b"d e f".to_vec()];
        let result = tokenize_batch_lines(&lines);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].len(), 3);
        assert_eq!(result[1].len(), 3);
    }

    #[test]
    fn test_tokenize_empty_line() {
        let line = b"";
        let fields = tokenize_line(line);
        assert_eq!(fields.len(), 0);
    }

    #[test]
    fn test_tokenize_single_quoted() {
        let line = b"'single quoted'";
        let fields = tokenize_line(line);
        assert_eq!(fields.len(), 1);
        assert_eq!(&line[fields[0].0..fields[0].1], b"'single quoted'");
    }

    /// Every line over an alphabet of the bytes the tokenizers treat specially, up to six
    /// bytes long, splits into the same tokens as the row reader's tokenizer.
    #[test]
    fn row_compatible_tokens_equal_the_row_tokenizer_on_all_short_lines() {
        let alphabet = b"a \t\r\n\x0c\"'[]";
        let mut scratch = Vec::new();
        let mut line = Vec::new();
        for len in 0..=6u32 {
            for mut code in 0..alphabet.len().pow(len) {
                line.clear();
                for _ in 0..len {
                    line.push(alphabet[code % alphabet.len()]);
                    code /= alphabet.len();
                }
                let text = std::str::from_utf8(&line).unwrap();
                for max_fields in [0, 1, 3, 10] {
                    let expected: Vec<&str> = crate::execution::datasource::row_tokens(text)
                        .take(max_fields)
                        .collect();
                    tokenize_line_row_compatible_into(&line, max_fields, &mut scratch);
                    let actual: Vec<&str> = scratch.iter().map(|&(start, end)| &text[start..end]).collect();
                    assert_eq!(actual, expected, "{text:?}, max_fields={max_fields}");
                }
            }
        }
    }

    #[test]
    fn test_tokenize_line_into_reusable_buffer() {
        let mut scratch = Vec::new();

        // First use
        let line1 = b"2024-01-01 hello world";
        tokenize_line_into(line1, &mut scratch);
        assert_eq!(scratch.len(), 3);
        assert_eq!(&line1[scratch[0].0..scratch[0].1], b"2024-01-01");

        // Reuse the same scratch for a different line
        let line2 = b"foo bar";
        tokenize_line_into(line2, &mut scratch);
        assert_eq!(scratch.len(), 2);
    }
}
