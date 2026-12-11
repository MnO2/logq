use super::*;
use crate::common;
use crate::common::types::Value;
use crate::execution::stream::Record;
use chrono;
use ordered_float::OrderedFloat;
use serde_json::Value as JsonValue;
use std::fs::File;
use std::io::{BufReader, Read};
use std::str::FromStr;

#[test]
fn test_jsonl_rejects_non_object_roots_without_panicking() {
    for input in ["[]", "null", "42", "true", r#""text""#] {
        let mut reader = ReaderBuilder::new("jsonl".to_string())
            .with_reader(input.as_bytes())
            .unwrap();
        assert!(reader.read_record().is_err(), "root: {input}");
    }
}

#[test]
fn test_jsonl_matches_existing_value_conversion_and_order() {
    let inputs = [
        r#"{"a":1,"b":2,"a":3,"nested":{"x":1,"y":2,"x":4}}"#,
        r#"{"escaped\u005fkey":"\uD83D\uDE00\n\t\\\"","array":[null,true,false,{},[],[1,"x"]]}"#,
        r#"{"lo":-9223372036854775808,"hi":9223372036854775807,"i32_below":-2147483649,"i32_above":2147483648,"above_2p53":9007199254740993,"float":1.0,"negative_zero":-0.0,"big_float":1e100}"#,
    ];
    for input in inputs {
        let parsed: JsonValue = serde_json::from_str(input).unwrap();
        let expected = json_to_data_model(&parsed);
        let mut reader = ReaderBuilder::new("jsonl".to_string())
            .with_reader(input.as_bytes())
            .unwrap();
        let actual = reader.read_record().unwrap().unwrap().into_variables();
        assert_eq!(Value::Object(Box::new(actual.clone())), expected, "{input}");
        assert_eq!(
            actual.keys().map(String::as_str).collect::<Vec<_>>(),
            parsed
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            "root order: {input}"
        );
        if let Some(Value::Object(nested)) = actual.get("nested") {
            assert_eq!(nested.keys().map(String::as_str).collect::<Vec<_>>(), ["x", "y"]);
        }
    }
    for out_of_range in [
        r#"{"u64":9223372036854775808}"#,
        r#"{"below":-9223372036854775809}"#,
        r#"{"u64":18446744073709551615}"#,
        r#"{"huge":18446744073709551616}"#,
        r#"{"inf":1e309}"#,
    ] {
        let mut reader = ReaderBuilder::new("jsonl".to_string())
            .with_reader(out_of_range.as_bytes())
            .unwrap();
        assert!(reader.read_record().is_err(), "must reject {out_of_range}");
    }
}

#[test]
fn test_jsonl_projection_keeps_whole_roots_and_original_field_order() {
    let input =
        r#"{"drop":0,"keep":{"child":[1,null,{"x":"value"}]},"second":2,"keep":{"child":[3,null]},"\u006eull":null}"#;
    let mut reader = ReaderBuilder::new("jsonl".to_string())
        .with_required_fields(vec!["second".into(), "keep".into(), "null".into(), "absent".into()])
        .with_reader(input.as_bytes())
        .unwrap();
    let actual = reader.read_record().unwrap().unwrap().into_variables();
    assert_eq!(
        actual.keys().map(String::as_str).collect::<Vec<_>>(),
        ["keep", "second", "null"]
    );
    let expected = json_to_data_model(
        &serde_json::from_str::<JsonValue>(r#"{"keep":{"child":[3,null]},"second":2,"null":null}"#).unwrap(),
    );
    assert_eq!(Value::Object(Box::new(actual)), expected);
}

#[test]
fn test_jsonl_empty_projection_validates_and_counts_every_object() {
    let input = "{\"x\":1}\n{}\r\n{\"x\": [true, null, {\"nested\": \"value\"}]}";
    let mut reader = ReaderBuilder::new("jsonl".to_string())
        .with_required_fields(vec![])
        .with_reader(input.as_bytes())
        .unwrap();
    for _ in 0..3 {
        assert!(reader.read_record().unwrap().unwrap().to_variables().is_empty());
    }
    assert!(reader.read_record().unwrap().is_none());
}

#[test]
fn test_jsonl_projection_preserves_validation_of_ignored_values() {
    let mut inputs: Vec<String> = [
        r#"{"keep":1,"omit":1e9999}"#,
        r#"{"keep":1,"omit":"\uD800"}"#,
        r#"{"keep":1,"omit":{"\uD800":0}}"#,
        r#"{"keep":1,"omit":[0,]}"#,
        r#"{"keep":1,"omit":01}"#,
        r#"{"keep":1,"omit":1e+}"#,
        r#"{"keep":1,"omit":{"x":true "y":false}}"#,
        r#"{"keep":1,"omit":0} garbage"#,
        r#"{"keep":1,"omit":0} {}"#,
        r#"{"keep":1,"omit":0,"omit":"\x"}"#,
        r#"{"keep":1,"omit": [false, 1e100, {"\u006eame":"\uD83D\uDE00"}]}"#,
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    for depth in [125, 126, 127, 128, 129, 160] {
        inputs.push(format!(
            "{{\"keep\":1,\"omit\":{}0{}}}",
            "[".repeat(depth),
            "]".repeat(depth)
        ));
    }
    for input in inputs {
        let expected = serde_json::from_str::<JsonValue>(&input);
        for fields in [vec![], vec!["keep".to_string()]] {
            let mut reader = ReaderBuilder::new("jsonl".to_string())
                .with_required_fields(fields)
                .with_reader(input.as_bytes())
                .unwrap();
            match (expected.as_ref(), reader.read_record()) {
                (Ok(_), Ok(Some(_))) => {}
                (Err(expected), Err(ReaderError::ParseJson(actual))) => {
                    assert_eq!(actual.to_string(), expected.to_string(), "{input}");
                }
                (_, actual) => panic!("validation mismatch for {input}: {actual:?}"),
            }
        }
    }
}

#[test]
fn test_jsonl_projection_is_preserved_across_multiple_files() {
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = (0..2).map(|i| dir.path().join(format!("{i}.jsonl"))).collect();
    for (i, path) in paths.iter().enumerate() {
        std::fs::write(path, format!("{{\"keep\":{i},\"omit\":\"payload\"}}\n")).unwrap();
    }
    let mut reader = ReaderBuilder::new("jsonl".to_string())
        .with_required_fields(vec!["keep".into()])
        .with_paths(&paths);
    for i in 0..2 {
        let actual = reader.read_record().unwrap().unwrap().into_variables();
        assert_eq!(actual.len(), 1);
        assert_eq!(actual.get("keep"), Some(&Value::Int(i)));
    }
    assert!(reader.read_record().unwrap().is_none());
}

#[test]
fn test_aws_elb_reader() {
    let content = r#"2015-11-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/ HTTP/1.1" "Mozilla/5.0 (Windows NT 5.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/46.0.2490.80 Safari/537.36" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#;
    let mut reader = ReaderBuilder::new("elb".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record().unwrap();
    let fields = ClassicLoadBalancerLogField::field_names();
    let data = vec![
        Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:33.559871Z").unwrap()),
        Value::String("elb1".to_string().into()),
        Value::Host(Box::new(common::types::parse_host("78.168.134.92:4586").unwrap())),
        Value::Host(Box::new(common::types::parse_host("10.0.0.215:80").unwrap())),
        Value::Float(OrderedFloat::from(0.000_036)),
        Value::Float(OrderedFloat::from(0.001_035)),
        Value::Float(OrderedFloat::from(0.000_025)),
        Value::String("200".to_string().into()),
        Value::String("200".to_string().into()),
        Value::Int(0),
        Value::Int(42355),
        Value::HttpRequest(Box::new(
            common::types::parse_http_request("GET https://example.com:443/ HTTP/1.1").unwrap(),
        )),
        Value::String(
            "Mozilla/5.0 (Windows NT 5.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/46.0.2490.80 Safari/537.36"
                .into(),
        ),
        Value::String("ECDHE-RSA-AES128-GCM-SHA256".to_string().into()),
        Value::String("TLSv1.2".to_string().into()),
        Value::Null,
        Value::Null,
    ];
    let expected: Option<Record> = Some(Record::new(fields, data));

    assert_eq!(expected, record);

    let content = r#"2015-11-07T18:45:37.691548Z elb1 176.219.166.226:48384 10.0.2.143:80 0.000023 0.000348 0.000025 200 200 0 41690 "GET http://example.com:80/?mode=json&after=&iteration=1 HTTP/1.1" "Mozilla/5.0 (Linux; Android 5.1.1; Nexus 5 Build/LMY48I; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/46.0.2490.76 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/52.0.0.12.18;]" - - arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354""#;
    let mut reader = ReaderBuilder::new("elb".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record().unwrap();
    let fields = ClassicLoadBalancerLogField::field_names();
    let data = vec![
        Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:37.691548Z").unwrap()),
        Value::String("elb1".to_string().into()),
        Value::Host(Box::new(common::types::parse_host("176.219.166.226:48384").unwrap())),
        Value::Host(Box::new(common::types::parse_host("10.0.2.143:80").unwrap())),
        Value::Float(OrderedFloat::from(0.000_023)),
        Value::Float(OrderedFloat::from(0.000_348)),
        Value::Float(OrderedFloat::from(0.000_025)),
        Value::String("200".to_string().into()),
        Value::String("200".to_string().into()),
        Value::Int(0),
        Value::Int(41690),
        Value::HttpRequest(Box::new(
            common::types::parse_http_request("GET http://example.com:80/?mode=json&after=&iteration=1 HTTP/1.1")
                .unwrap(),
        )),
        Value::String(
            "Mozilla/5.0 (Linux; Android 5.1.1; Nexus 5 Build/LMY48I; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/46.0.2490.76 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/52.0.0.12.18;]"
                .into(),
        ),
        Value::String("-".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String(
            "arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067"
                .to_string()
                .into(),
        ),
        Value::String("Root=1-58337262-36d228ad5d99923122bbe354".to_string().into()),
    ];
    let expected: Option<Record> = Some(Record::new(fields, data));

    assert_eq!(expected, record)
}

#[test]
fn test_aws_alb_reader() {
    let content = r#"http 2018-07-02T22:23:00.186641Z app/my-loadbalancer/50dc6c495c0c9188 192.168.131.39:2817 10.0.0.1:80 0.000 0.001 0.000 200 200 34 366 "GET http://www.example.com:80/ HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354" "-" "-" 0 2018-07-02T22:22:48.364000Z "forward" "-" "-""#;
    let mut reader = ReaderBuilder::new("alb".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record().unwrap();
    let fields = ApplicationLoadBalancerLogField::field_names();
    let data = vec![
        Value::String("http".to_string().into()),
        Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-07-02T22:23:00.186641Z").unwrap()),
        Value::String("app/my-loadbalancer/50dc6c495c0c9188".to_string().into()),
        Value::Host(Box::new(common::types::parse_host("192.168.131.39:2817").unwrap())),
        Value::Host(Box::new(common::types::parse_host("10.0.0.1:80").unwrap())),
        Value::Float(OrderedFloat::from(0.000)),
        Value::Float(OrderedFloat::from(0.001)),
        Value::Float(OrderedFloat::from(0.000)),
        Value::String("200".to_string().into()),
        Value::String("200".to_string().into()),
        Value::Int(34),
        Value::Int(366),
        Value::HttpRequest(Box::new(
            common::types::parse_http_request("GET http://www.example.com:80/ HTTP/1.1").unwrap(),
        )),
        Value::String("curl/7.46.0".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String(
            "arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067".into(),
        ),
        Value::String("Root=1-58337262-36d228ad5d99923122bbe354".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String("0".to_string().into()),
        Value::String("2018-07-02T22:22:48.364000Z".to_string().into()),
        Value::String("forward".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String("-".to_string().into()),
    ];
    let expected: Option<Record> = Some(Record::new(fields, data));

    assert_eq!(expected, record);
}

#[test]
fn test_aws_s3_reader() {
    let content = r#"79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be awsexamplebucket [06/Feb/2019:00:00:38 +0000] 192.0.2.3 79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be 3E57427F3EXAMPLE REST.GET.VERSIONING - "GET /awsexamplebucket?versioning HTTP/1.1" 200 - 113 - 7 - "-" "S3Console/0.4" - s9lzHYrFp76ZVxRcpX9+5cjAnEH2ROuNkd2BHfIa6UkFVdtjf5mKR3/eTPFvsiP/XV/VLi31234= SigV2 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader awsexamplebucket.s3.amazonaws.com TLSV1.1"#;
    let mut reader = ReaderBuilder::new("s3".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record().unwrap();
    let fields = S3Field::field_names();
    let data = vec![
        Value::String(
            "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"
                .to_string()
                .into(),
        ),
        Value::String("awsexamplebucket".to_string().into()),
        Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-02-06T00:00:38+00:00").unwrap()),
        Value::String("192.0.2.3".to_string().into()),
        Value::String(
            "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"
                .to_string()
                .into(),
        ),
        Value::String("3E57427F3EXAMPLE".to_string().into()),
        Value::String("REST.GET.VERSIONING".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String("GET /awsexamplebucket?versioning HTTP/1.1".to_string().into()),
        Value::Int(200),
        Value::String("-".to_string().into()),
        Value::Int(113),
        Value::Null,
        Value::Int(7),
        Value::Null,
        Value::String("-".to_string().into()),
        Value::String("S3Console/0.4".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String(
            "s9lzHYrFp76ZVxRcpX9+5cjAnEH2ROuNkd2BHfIa6UkFVdtjf5mKR3/eTPFvsiP/XV/VLi31234="
                .to_string()
                .into(),
        ),
        Value::String("SigV2".to_string().into()),
        Value::String("ECDHE-RSA-AES128-GCM-SHA256".to_string().into()),
        Value::String("AuthHeader".to_string().into()),
        Value::String("awsexamplebucket.s3.amazonaws.com".to_string().into()),
        Value::String("TLSV1.1".to_string().into()),
    ];
    let expected: Option<Record> = Some(Record::new(fields, data));

    assert_eq!(expected, record);
}

#[test]
fn test_squid_reader() {
    let content = r#"1515734740.494      1 [MASKEDIPADDRESS] TCP_DENIED/407 3922 CONNECT d.dropbox.com:443 - HIER_NONE/- text/html"#;
    let mut reader = ReaderBuilder::new("squid".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record().unwrap();
    let fields = SquidLogField::field_names();
    let data = vec![
        Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.494+00:00").unwrap()),
        Value::Int(1),
        Value::String("MASKEDIPADDRESS".to_string().into()),
        Value::String("TCP_DENIED/407".to_string().into()),
        Value::Int(3922),
        Value::String("CONNECT".to_string().into()),
        Value::String("d.dropbox.com:443".to_string().into()),
        Value::String("-".to_string().into()),
        Value::String("HIER_NONE/-".to_string().into()),
        Value::String("text/html".to_string().into()),
    ];
    let expected: Option<Record> = Some(Record::new(fields, data));

    assert_eq!(expected, record);
}

#[test]
fn test_reader_on_empty_input() {
    let content = r#"                   \n          "#;
    let mut reader = ReaderBuilder::new("elb".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record();

    assert!(record.is_err())
}

#[test]
fn test_reader_on_malformed_input() {
    let content = r#"2015-11-07T18:45:37.691548Z elb1 176.219.166.226:48384 10.0.2.143:80 0.000 on=1 HTTP/1.1" "Mozilla/5.0 (Linux; Android 5.137.36 (KHTML, like Gecko) Version/4.0 Chrome/46.0.2490.76 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/52.0.0.12.18;]" - - arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354""#;
    let mut reader = ReaderBuilder::new("elb".to_string())
        .with_reader(BufReader::new(content.as_bytes()))
        .unwrap();
    let record = reader.read_record();

    assert!(record.is_err())
}

#[test]
fn test_idempotent_property() {
    for field_name in ClassicLoadBalancerLogField::field_names().iter() {
        let field_enum = ClassicLoadBalancerLogField::from_str(field_name).unwrap();
        let format_field_name = format!("{}", field_enum);
        assert_eq!(&format_field_name, field_name)
    }
}

#[test]
fn test_alb_field_from_str_matches_schema_names() {
    for (idx, field_name) in ApplicationLoadBalancerLogField::field_names().iter().enumerate() {
        let parsed = ApplicationLoadBalancerLogField::from_str(field_name)
            .unwrap_or_else(|e| panic!("failed to parse ALB field `{field_name}`: {e}"));
        assert_eq!(parsed as usize, idx, "index mismatch for `{field_name}`");
    }
}

#[cfg(unix)]
#[test]
fn test_open_path_and_compression_on_fifo() {
    let dir = tempfile::tempdir().unwrap();
    let fifo_path = dir.path().join("pipe.jsonl");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("mkfifo should run on unix");
    assert!(status.success(), "mkfifo failed");

    let payload = "{\"a\":1}\n{\"a\":2}\n";
    let writer_path = fifo_path.clone();
    let writer = std::thread::spawn(move || {
        let mut f = File::create(&writer_path).unwrap();
        std::io::Write::write_all(&mut f, payload.as_bytes()).unwrap();
    });

    // `path_is_compressed` must not read bytes from the FIFO (or block waiting to rewind).
    // Open directly via `open_path` while the writer feeds the pipe.
    let mut rdr = open_path(&fifo_path).unwrap();
    let mut got = String::new();
    rdr.read_to_string(&mut got).unwrap();
    writer.join().unwrap();
    assert_eq!(got, payload);

    // Also test a gzip-compressed payload streamed over a FIFO with no `.gz` extension.
    let gz_fifo = dir.path().join("gz_pipe.jsonl");
    let status = std::process::Command::new("mkfifo").arg(&gz_fifo).status().unwrap();
    assert!(status.success());
    let gz_writer_path = gz_fifo.clone();
    let gz_writer = std::thread::spawn(move || {
        use flate2::Compression as FlateCompression;
        use flate2::write::GzEncoder;
        let f = File::create(&gz_writer_path).unwrap();
        let mut enc = GzEncoder::new(f, FlateCompression::fast());
        std::io::Write::write_all(&mut enc, payload.as_bytes()).unwrap();
        enc.finish().unwrap();
    });
    let mut gz_rdr = open_path(&gz_fifo).unwrap();
    let mut gz_got = String::new();
    gz_rdr.read_to_string(&mut gz_got).unwrap();
    gz_writer.join().unwrap();
    assert_eq!(gz_got, payload);
}

#[test]
fn test_elb_is_time_ordered() {
    assert_eq!(is_time_ordered("elb"), Some("timestamp"));
}

#[test]
fn test_alb_is_time_ordered() {
    assert_eq!(is_time_ordered("alb"), Some("timestamp"));
}

#[test]
fn test_s3_is_not_time_ordered() {
    assert_eq!(is_time_ordered("s3"), None);
}

#[test]
fn test_parse_utc_timestamp_rejects_trailing_and_non_digit_garbage() {
    assert!(parse_utc_timestamp("2019-06-07T18:45:33Z").is_ok());
    assert!(parse_utc_timestamp("2019-06-07T18:45:33.559871Z").is_ok());
    assert!(parse_utc_timestamp("2019-06-07T18:45:33.123456789012Z").is_ok());
    for bad in [
        "2019-06-07T18:45:33GARBAGEZ",
        "2019-06-07T18:45:33.123456789GARBAGEZ",
        "2019-06-07T18:45:33.Z",
        "2019-06-07T18X45Y33Z",
    ] {
        assert!(
            parse_utc_timestamp(bad).is_err(),
            "expected parse_utc_timestamp to reject `{bad}`"
        );
    }
}

#[test]
fn test_parse_s3_and_epoch_timestamps() {
    assert_eq!(
        parse_s3_timestamp(b"[06/Feb/2019:00:00:38 +0000]"),
        Some(chrono::DateTime::parse_from_rfc3339("2019-02-06T00:00:38+00:00").unwrap())
    );
    assert_eq!(
        parse_s3_timestamp(b"[06/Feb/2019:13:55:36 -0700]"),
        Some(chrono::DateTime::parse_from_rfc3339("2019-02-06T13:55:36-07:00").unwrap())
    );
    for bad in [
        b"06/Feb/2019:00:00:38 +0000".as_slice(),
        b"[06/Feb/2019:23:59:60 +0000]",
        b"[32/Feb/2019:00:00:00 +0000]",
        b"[]",
        b"-",
    ] {
        assert!(parse_s3_timestamp(bad).is_none(), "should reject {bad:?}");
    }

    assert_eq!(
        parse_epoch_timestamp(b"1515734740.494"),
        Some(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.494+00:00").unwrap())
    );
    assert_eq!(
        parse_epoch_timestamp(b"1515734740"),
        Some(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40+00:00").unwrap())
    );
    assert_eq!(
        parse_epoch_timestamp(b"0"),
        Some(chrono::DateTime::parse_from_rfc3339("1970-01-01T00:00:00+00:00").unwrap())
    );
    assert_eq!(
        parse_epoch_timestamp(b"-0.000"),
        Some(chrono::DateTime::parse_from_rfc3339("1970-01-01T00:00:00+00:00").unwrap())
    );
    assert_eq!(
        parse_epoch_timestamp(b"-1.25"),
        Some(chrono::DateTime::parse_from_rfc3339("1969-12-31T23:59:58.750+00:00").unwrap())
    );
    assert_eq!(
        parse_epoch_timestamp(b"1515734740.123456789999"),
        Some(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.123456789+00:00").unwrap())
    );
    for bad in [
        b"".as_slice(),
        b"-",
        b"+",
        b".5",
        b"1515734740.",
        b"1.2.3",
        b"1515734740.49a",
        b"1e9",
        b"NaN",
        b"inf",
        b"99999999999999999999",
    ] {
        assert!(parse_epoch_timestamp(bad).is_none(), "should reject {bad:?}");
    }
}

#[test]
fn test_squid_is_not_time_ordered() {
    assert_eq!(is_time_ordered("squid"), None);
}

#[test]
fn test_jsonl_is_not_time_ordered() {
    assert_eq!(is_time_ordered("jsonl"), None);
}
