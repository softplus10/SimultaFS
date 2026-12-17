//! Exercise the real CLI, SDK endpoint routing and SigV4 signing against local HTTP.
//! No cloud credentials or external S3 service are required.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

fn run_check(status: &str) -> (std::process::Output, String) {
    run_checks(&[status])
}

fn run_checks(statuses: &[&str]) -> (std::process::Output, String) {
    run_s3("check", statuses)
}

fn run_s3(command: &str, statuses: &[&str]) -> (std::process::Output, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let statuses: Vec<_> = statuses.iter().map(|s| (*s).to_owned()).collect();
    let server = thread::spawn(move || {
        let mut requests = String::new();
        for status in statuses {
            let deadline = Instant::now() + Duration::from_secs(15);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "SDK did not connect");
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("accept failed: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&stream);
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut request).unwrap() > 0);
                assert!(request.len() < 65536);
            }
            let length = request
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            assert!(length < 65536);
            reader.read_exact(&mut vec![0; length]).unwrap();
            write!(stream, "HTTP/1.1 {status}\r\nContent-Length: 0\r\nx-amz-bucket-region: us-east-1\r\nConnection: close\r\n\r\n").unwrap();
            requests.push_str(&request);
        }
        requests
    });
    let output = Command::new(env!("CARGO_BIN_EXE_simultafs"))
        .args([
            "s3",
            command,
            "--bucket",
            "simultafs-test",
            "--region",
            "us-east-1",
            "--endpoint-url",
            &endpoint,
            "--force-path-style",
            "--timeout-seconds",
            "5",
        ])
        .env("S3_ACCESS_KEY_ID", "simultafs-test-key")
        .env("S3_SECRET_ACCESS_KEY", "simultafs-test-secret")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_SESSION_TOKEN")
        .env_remove("S3_SESSION_TOKEN")
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    (output, server.join().unwrap())
}

#[test]
fn bucket_check_retries_transient_service_failure() {
    let (output, requests) = run_checks(&["503 Service Unavailable", "200 OK"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(requests.matches("HEAD /simultafs-test/").count(), 2);
}

#[test]
fn bucket_check_sends_signed_head_without_writing() {
    let (output, request) = run_check("200 OK");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        request.starts_with("HEAD /simultafs-test/ HTTP/1.1\r\n"),
        "{request}"
    );
    let headers = request.to_ascii_lowercase();
    assert!(headers.contains("authorization: aws4-hmac-sha256 "));
    assert!(headers.contains("credential=simultafs-test-key/"));
    assert!(headers.contains("/us-east-1/s3/aws4_request"));
    assert!(String::from_utf8_lossy(&output.stdout).contains("S3 bucket access verified"));
}

#[test]
fn bucket_access_denied_is_a_failure() {
    let (output, _) = run_check("403 Forbidden");
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("access verified"));
}

#[test]
fn partial_credentials_are_rejected() {
    let output = Command::new(env!("CARGO_BIN_EXE_simultafs"))
        .args([
            "s3",
            "check",
            "--bucket",
            "simultafs-test",
            "--region",
            "auto",
        ])
        .env("S3_ACCESS_KEY_ID", "incomplete-test-key")
        .env_remove("S3_SECRET_ACCESS_KEY")
        .env_remove("S3_SESSION_TOKEN")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("set both S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY"));
    assert!(!error.contains("incomplete-test-key"));
}

#[test]
fn aws_credentials_are_not_used_as_a_fallback() {
    let output = Command::new(env!("CARGO_BIN_EXE_simultafs"))
        .args(["s3", "check", "--bucket", "simultafs-test"])
        .env_remove("S3_ACCESS_KEY_ID")
        .env_remove("S3_SECRET_ACCESS_KEY")
        .env_remove("S3_SESSION_TOKEN")
        .env("AWS_ACCESS_KEY_ID", "unused-aws-key")
        .env("AWS_SECRET_ACCESS_KEY", "unused-aws-secret")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("set both S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY"));
    assert!(!error.contains("unused-aws-secret"));
}

#[test]
fn capabilities_rejects_ignored_create_condition_and_attempts_cleanup() {
    let (output, requests) = run_s3(
        "capabilities",
        &[
            "200 OK",
            "200 OK\r\nETag: \"first\"",
            "200 OK\r\nETag: \"duplicate\"",
            "403 Forbidden",
        ],
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("If-None-Match"), "{error}");
    assert!(error.contains("cleanup failed"), "{error}");
    let path = requests
        .lines()
        .find_map(|line| line.strip_prefix("PUT "))
        .unwrap();
    // The SDK may append an operation-specific x-id query parameter.
    let path = path.split(['?', ' ']).next().unwrap();
    assert!(path.starts_with("/simultafs-test/simultafs-probe-"));
    assert_eq!(requests.matches(&format!("PUT {path}")).count(), 2);
    assert!(requests.contains(&format!("DELETE {path}")));
    assert_eq!(
        requests
            .to_ascii_lowercase()
            .matches("if-none-match: *")
            .count(),
        2
    );
}

#[test]
fn capabilities_does_not_delete_after_create_conflict() {
    let (output, requests) = run_s3(
        "capabilities",
        &[
            "200 OK",
            "412 Precondition Failed",
            // The SDK transport checks whether a retry wrote identical bytes.
            "200 OK\r\nETag: \"existing\"",
        ],
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("probe key already exists"), "{error}");
    assert!(!error.contains("cleanup failed"), "{error}");
    assert!(!requests.contains("DELETE "));
}
