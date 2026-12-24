//! Splits a line of a fixed format into the byte ranges of its fields, with memchr.
//!
//! The format says which fields stand between quotes (`Delimiter`), so a quote or bracket anywhere else
//! is a character like others. What a client sent is written between the quotes as it is: "This field may
//! include unescaped quotes from the user input" (AWS, of the request, the referer and the user agent of
//! S3). So the next quote is only taken for the closing one if the rest of the line then reads as the
//! format says. Otherwise a later one is.

use crate::execution::datasource::{Delimiter, Field};
use memchr::{memchr, memchr_iter, memchr2, memchr3};

type Span = (usize, usize);

/// Put the byte range of each of `fields` into `spans`, without its quotes or brackets. There are fewer
/// spans than fields if the line ends early, and what comes after the last field is not read.
pub(crate) fn tokenize_line_into(line: &[u8], fields: &[Field], spans: &mut Vec<Span>) {
    spans.clear();
    let end = split(line, 0, fields, false, spans);
    if !end.is_some_and(|end| is_whole(line, end)) {
        split_around_inner_quotes(line, fields, spans);
    }
}

fn skip_spaces(line: &[u8], pos: usize) -> usize {
    let spaces = line[pos..].iter().take_while(|b| b.is_ascii_whitespace());
    pos + spaces.count()
}

/// Whether a field can end before `pos`.
fn is_boundary(line: &[u8], pos: usize) -> bool {
    line.get(pos).is_none_or(u8::is_ascii_whitespace)
}

fn end_of_word(line: &[u8], pos: usize) -> usize {
    memchr2(b' ', b'\t', &line[pos..]).map_or(line.len(), |n| pos + n)
}

/// The closing bracket of the field that opens at `pos`, if there is one.
fn closing_bracket(line: &[u8], pos: usize) -> Option<usize> {
    let mut brackets = memchr_iter(b']', &line[pos..]).map(|n| pos + n);
    brackets.find(|&end| is_boundary(line, end + 1))
}

/// Split `line` from `pos` on into `fields`, where the next quote always closes a quoted field. Returns
/// where the last one ends, or `None` if the line does not read like that: a quote is left inside or
/// between fields, or one is not closed. `after_quotes` is whether a quoted field comes before `pos`:
/// until then, a quote is part of a field without delimiters, such as the key of an S3 object.
fn split(
    line: &[u8],
    mut pos: usize,
    fields: &[Field],
    mut after_quotes: bool,
    spans: &mut Vec<Span>,
) -> Option<usize> {
    for field in fields {
        pos = skip_spaces(line, pos);
        if pos == line.len() {
            break;
        }
        let start = pos;
        if field.delimiter == Delimiter::Quotes && line[pos] == b'"' {
            let end = memchr(b'"', &line[start + 1..]).map(|n| start + 1 + n)?;
            pos = end + 1;
            if !is_boundary(line, pos) {
                return None;
            }
            after_quotes = true;
            spans.push((start + 1, end));
            continue;
        }
        if field.delimiter == Delimiter::Brackets && line[pos] == b'[' {
            if let Some(end) = closing_bracket(line, pos) {
                spans.push((start + 1, end));
                pos = end + 1;
                continue;
            }
        }
        pos = if after_quotes {
            let end = memchr3(b' ', b'\t', b'"', &line[pos..]).map_or(line.len(), |n| pos + n);
            if !is_boundary(line, end) {
                return None;
            }
            end
        } else {
            end_of_word(line, pos)
        };
        spans.push((start, pos));
    }
    Some(pos)
}

/// Whether the quotes at `open` and `end`, with none between them, are around a field.
fn is_pair(line: &[u8], open: usize, end: usize) -> bool {
    line[open - 1].is_ascii_whitespace() && is_boundary(line, end + 1)
}

/// Whether what comes after the last field, at `pos`, has no quote that is left over: a new version of
/// a format can have more fields there.
fn is_whole(line: &[u8], pos: usize) -> bool {
    let mut quotes = memchr_iter(b'"', &line[pos..]).map(|n| pos + n);
    while let Some(open) = quotes.next() {
        if !quotes.next().is_some_and(|end| is_pair(line, open, end)) {
            return false;
        }
    }
    true
}

/// Split `line` from `pos` on, where a quoted field has ended, up to the next field with quotes. Returns
/// where that one starts and the fields that are left, or `None` if the line is not as the format says.
fn split_to_quotes<'f>(
    line: &[u8],
    mut pos: usize,
    mut fields: &'f [Field],
    spans: &mut Vec<Span>,
) -> Option<(usize, &'f [Field])> {
    while let Some((field, rest)) = fields.split_first() {
        pos = skip_spaces(line, pos);
        if pos == line.len() {
            break;
        }
        if field.delimiter == Delimiter::Quotes {
            if line[pos] == b'"' {
                break;
            }
            if &line[pos..end_of_word(line, pos)] != b"-" {
                return None;
            }
        }
        pos = split(line, pos, std::slice::from_ref(field), true, spans)?;
        fields = rest;
    }
    Some((pos, fields))
}

/// How well a line reads from a field on: how many of its fields have quotes, then how many there are.
/// The more have quotes, the fewer are left inside of them. Not the other way round, because a line from
/// before a format got its last fields is short, and words of a text could stand for them.
type Score = (usize, usize);

/// Split a line with quotes inside its fields. Of all the ways to close its fields so that the line reads
/// as the format says, this is the one with the best score, and of those the one with the first quotes.
#[cold]
fn split_around_inner_quotes(line: &[u8], fields: &[Field], spans: &mut Vec<Span>) {
    let is_quoted = |index: &usize| fields[*index].delimiter == Delimiter::Quotes;
    let quotes: Vec<usize> = memchr_iter(b'"', line).collect();
    // `is_whole` behind each of `quotes`, from the last one on: a text can have thousands of them, and to
    // look at the rest of the line for each would take as many times as long.
    let mut whole_from = vec![false; quotes.len()];
    whole_from.push(true);
    for n in (0..quotes.len().saturating_sub(1)).rev() {
        whole_from[n] = quotes[n] > 0 && is_pair(line, quotes[n], quotes[n + 1]) && whole_from[n + 2];
    }
    let is_whole = |pos: usize| whole_from[quotes.partition_point(|&quote| quote < pos)];
    let closing: Vec<usize> = quotes
        .iter()
        .copied()
        .filter(|&quote| is_boundary(line, quote + 1))
        .collect();
    // For each quoted field and each of `closing`: which one from there on closes the field best, and its
    // score. From the last field to the first, because that depends on the ones behind it.
    let mut best: Vec<Vec<(Score, usize)>> = vec![Vec::new(); fields.len()];
    let best_after = |best: &[Vec<(Score, usize)>], index: usize, open: usize| {
        let first = closing.partition_point(|&quote| quote <= open);
        best[index].get(first).copied().unwrap_or(((0, 0), line.len()))
    };
    for index in (0..fields.len()).rev().filter(is_quoted) {
        let mut found = ((0, 0), line.len());
        let mut found_from = Vec::with_capacity(closing.len());
        for &end in closing.iter().rev() {
            spans.clear();
            // A format writes one space between two fields.
            let is_end = !line.get(end + 2).is_some_and(u8::is_ascii_whitespace);
            let rest = is_end.then(|| split_to_quotes(line, end + 1, &fields[index + 1..], spans));
            let score = match rest.flatten() {
                Some((next, _)) if next == line.len() => (1, 1 + spans.len()),
                Some((next, [])) if is_whole(next) => (1, 1 + spans.len()),
                Some((_, [])) | None => (0, 0),
                Some((next, left)) => {
                    let ((quoted, count), _) = best_after(&best, fields.len() - left.len(), next);
                    (1 + quoted, 1 + spans.len() + count)
                }
            };
            if score >= found.0 {
                found = (score, end);
            }
            found_from.push(found);
        }
        found_from.reverse();
        best[index] = found_from;
    }

    spans.clear();
    let mut pos = 0;
    for (index, field) in fields.iter().enumerate() {
        pos = skip_spaces(line, pos);
        if pos == line.len() {
            return;
        }
        if is_quoted(&index) && line[pos] == b'"' {
            let (_, end) = best_after(&best, index, pos);
            spans.push((pos + 1, end));
            pos = line.len().min(end + 1);
        } else {
            pos = split(line, pos, std::slice::from_ref(field), false, spans).unwrap_or(line.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::log_schema::LogSchema;

    fn fields_of<'a>(format: &str, line: &'a str) -> Vec<&'a str> {
        let mut spans = vec![(7, 7)];
        tokenize_line_into(line.as_bytes(), LogSchema::from_format(format).fields(), &mut spans);
        spans.iter().map(|&(start, end)| &line[start..end]).collect()
    }

    /// An S3 line up to `tls_version`, and what its fields are.
    fn s3(request: &str, referer: &str, agent: &str) -> (String, Vec<String>) {
        let line = format!(
            r#"o b [06/Feb/2026:00:00:38 +0000] ip req id GET k "{request}" 200 - 1 2 3 4 "{referer}" "{agent}" v h SigV4 c a e t"#
        );
        let mut fields: Vec<_> = "o b [06/Feb/2026:00:00:38_+0000] ip req id GET k".split(' ').collect();
        fields[2] = "06/Feb/2026:00:00:38 +0000";
        fields.extend([request, "200", "-", "1", "2", "3", "4", referer, agent]);
        fields.extend("v h SigV4 c a e t".split(' '));
        (line, fields.into_iter().map(str::to_string).collect())
    }

    #[test]
    fn fields_are_without_their_delimiters() {
        let (line, fields) = s3("GET / HTTP/1.1", "", "a b  c");
        assert_eq!(fields_of("s3", &line), fields);
        let line = "15.4   1 [1.2.3.4] TCP/200\t39 GET 'u \"b - [x] t/h more";
        let fields = ["15.4", "1", "1.2.3.4", "TCP/200", "39", "GET", "'u", "\"b", "-", "[x]"];
        assert_eq!(fields_of("squid", line), fields);
        assert_eq!(fields_of("squid", "15.4 1 [::1]:80")[2], "[::1]:80");
        assert!(fields_of("elb", "").is_empty());
    }

    /// Every short text of quotes, spaces and other characters, in each field that a client writes.
    #[test]
    fn a_field_is_read_as_it_is_whatever_quotes_it_has() {
        let mut texts = vec![String::new()];
        let mut from = 0;
        for _ in 0..5 {
            let longer: Vec<_> = texts[from..]
                .iter()
                .flat_map(|text| ["\"", " ", "a", "-"].map(|c| format!("{text}{c}")))
                .collect();
            from = texts.len();
            texts.extend(longer);
        }
        for text in &texts {
            for (request, referer, agent) in [(&**text, "r", "u x"), ("GET /", text, "u x"), ("GET /", "-", text)] {
                check(request, referer, agent);
            }
        }
        // With quotes in both, it can be a guess where the first ends, but not where the second does.
        for referer in texts.iter().filter(|text| text.len() < 5) {
            for agent in texts.iter().filter(|text| text.len() < 5) {
                check("GET /?\"a b\" x", referer, agent);
            }
        }
    }

    /// The same for the formats of the load balancers, whose lines have got longer over the years.
    #[test]
    fn quotes_in_the_fields_of_a_load_balancer() {
        let texts = [
            "",
            "-",
            "a",
            "\"",
            "a \"b\" c",
            "\"a\"",
            "\" - ",
            "- \"",
            "a \"b\" 1 2 3 4 5 6 7 8 9",
            "a \"b\" - - - - - - - - - \"-\" -",
            "\\\"a b\\\"",
        ];
        let before = "t lb 1.1.1.1:1 - 1 2 3 200 200 5 6";
        let elb = "c p arn \"Root=1\"".split(' ').collect::<Vec<_>>();
        let alb = "c p arn \"Root=1\" \"e.com\" \"-\" 0 t \"a,b\" \"-\" \"-\" \"1.1.1.1:80\" \"200\" \"-\" \"-\" TID \"-\" \"-\" \"-\" ip - -";
        let alb = alb.split(' ').collect::<Vec<_>>();
        for (format, before, after) in [
            ("elb", before.to_string(), &elb[..2]),
            ("elb", before.to_string(), &elb),
            ("alb", format!("h {before}"), &alb[..11]),
            ("alb", format!("h {before}"), &alb[..19]),
            ("alb", format!("h {before}"), &alb),
        ] {
            let count = before.split(' ').count();
            for (request, agent) in texts.iter().flat_map(|request| texts.map(|agent| (request, agent))) {
                let line = format!("{before} \"{request}\" \"{agent}\" {}", after.join(" "));
                let found = fields_of(format, &line);
                assert_eq!(found[..count].join(" "), before, "{line}");
                assert_eq!(found[count..count + 2], [*request, agent], "{line}");
                let after: Vec<_> = after.iter().map(|field| field.trim_matches('"')).collect();
                assert_eq!(found[count + 2..], after, "{line}");
            }
        }
    }

    /// The referer and the agent are next to each other, so `" "` in one of them can be what separates
    /// them. Nothing of them is lost, and all other fields are what they are.
    fn check(request: &str, referer: &str, agent: &str) {
        let (line, fields) = s3(request, referer, agent);
        // The line of an older version, and of the current one.
        for newest in [&[][..], &["-", "Yes", "us-east-1"]] {
            let (mut line, mut fields) = (line.clone(), fields_ref(&fields));
            newest.iter().for_each(|field| line += &format!(" {field}"));
            fields.extend(newest);
            let found = fields_of("s3", &line);
            assert_eq!((&found[..15], &found[17..]), (&fields[..15], &fields[17..]), "{line}");
            let both = found[15..17].join("\" \"");
            assert_eq!(both, fields[15..17].join("\" \""), "{line}");
            if both.as_bytes().windows(3).filter(|w| w == b"\" \"").count() == 1 {
                assert_eq!(found, fields, "{line}");
            }
        }
    }

    fn fields_ref(fields: &[String]) -> Vec<&str> {
        fields.iter().map(String::as_str).collect()
    }

    /// A quote that is not closed runs to the end of the line, and the fields after it are missing.
    #[test]
    fn a_line_that_ends_in_a_quoted_field() {
        let (line, fields) = s3("GET /", "r", "a b");
        for end in line.find("ip").unwrap()..=line.len() {
            let found = fields_of("s3", &line[..end]);
            let whole = found.len().saturating_sub(1);
            assert_eq!(found[..whole], fields_ref(&fields)[..whole], "{}", &line[..end]);
        }
        assert_eq!(fields_of("s3", &line[..line.find(" b\"").unwrap()])[16], "a");
    }

    /// Not what a format says, and read as if it had said so.
    #[test]
    fn a_word_in_the_place_of_a_quoted_field() {
        let line = r#"t lb c b 1 2 3 200 200 0 0 "GET / HTTP/1.1" agent cipher proto arn "Root=1""#;
        let fields = fields_of("elb", line);
        assert_eq!(
            fields[11..],
            ["GET / HTTP/1.1", "agent", "cipher", "proto", "arn", "Root=1"]
        );
    }
}
