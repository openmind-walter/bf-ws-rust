use regex::Regex;

fn main() {
    let data = r#""mc":[{"id":"1.230911211"},{"id":"2.345678901"}]"#;
    let id = extract_next_mc_id(data).unwrap_or("ID not found".to_string());
    println!("Extracted ID: {}", id);
}

fn extract_next_mc_id(data: &str) -> Option<String> {
    // Regex to find the id next to "mc":[
    let re = Regex::new(r#""mc":\[\{"id":"([0-9]+\.[0-9]+)""#).unwrap();
    if let Some(captures) = re.captures(data) {
        if let Some(id) = captures.get(1) {
            return Some(id.as_str().to_string());
        }
    }
    None
}
