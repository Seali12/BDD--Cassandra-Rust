/// Takes a csv formatted line and converts it to a string vector
/// where each element is a parameter
pub fn csv_parse_line(line: &str) -> Vec<String> {
    line.split(',').map(|s| s.to_string()).collect()
}

/// Formats a line as a csv line, splitting each parameter by a comma
pub fn csv_encode_line(line: &[String]) -> String {
    line.join(",")
}
