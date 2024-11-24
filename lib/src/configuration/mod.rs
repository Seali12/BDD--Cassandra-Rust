use std::{
    collections::HashMap,
    env::args,
    fs, io,
    str::{FromStr, Lines},
};

/// key-value pair with the configuration
#[derive(Debug, Clone)]
pub struct Configuration {
    values: HashMap<String, String>,
}

impl Default for Configuration {
    fn default() -> Self {
        Self::new()
    }
}

/// Configuration values readables from a file and/or from command line
///
/// Configuration from a file is readable as:
/// '''
/// key1=value1
/// key2=value2
/// '''
///
/// Configuration from command line is readable as:
/// '''
/// cargo run key1=value1 key2=value2
/// '''
impl Configuration {
    pub fn new() -> Self {
        Self {
            values: HashMap::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.values.len()
    }
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
    /// Reads a configuration file and converts it to a Configuration struct
    pub fn read(path: &str) -> io::Result<Self> {
        // Read configuration file
        let content: String = fs::read_to_string(path)?;

        Ok(Self::parse(&content))
    }
    /// Gets a configuration value
    pub fn get<T: FromStr>(&self, key: &str) -> Option<T> {
        self.values.get(key).and_then(|v| v.parse().ok())
    }
    /// Sets a configuration value
    pub fn set<T: ToString>(&mut self, key: &str, value: T) {
        self.values.insert(key.to_string(), value.to_string());
    }
    /// Parses a configuration file with format 'key=value' and converts it to a Configuration struct
    pub fn parse(text: &str) -> Self {
        let mut config: Configuration = Configuration::new();
        let lines: Lines<'_> = text.lines();

        for line in lines {
            let mut parts: std::str::Split<'_, char> = line.split('=');
            let key: Option<&str> = parts.next();
            let value: Option<&str> = parts.next();

            if let (Some(key), Some(value)) = (key, value) {
                if key.trim_start().starts_with('#') {
                    continue;
                }

                config.set(key.trim(), Self::parse_value(value));
            }
        }

        config
    }
    /// Receives a value and if neccessary, removes quotes
    pub fn parse_value(value: &str) -> String {
        let trim_value: &str = value.trim();

        if trim_value.starts_with('"') && trim_value.ends_with('"') {
            trim_value[1..trim_value.len() - 1].to_string()
        } else {
            trim_value.to_string()
        }
    }
    /// Takes a parameter vector in format 'key=value' and converts it to a Configuration struct
    pub fn from_parameters(parameters: &[&str]) -> Self {
        let mut config: Configuration = Configuration::new();

        for parameter in parameters {
            let mut parts: std::str::Split<'_, char> = parameter.split('=');
            let key: Option<&str> = parts.next();
            let value: Option<&str> = parts.next();

            if let (Some(key), Some(value)) = (key, value) {
                config.set(key, Self::parse_value(value));
            }
        }

        config
    }
    /// It's the same as 'from_parameters' but if a 'config' parameters is found,
    /// it reads the configuration file in that parameters and merges the values
    /// from both origins
    pub fn from_parameters_and_read(parameters: &[&str]) -> io::Result<Self> {
        let mut config: Configuration = Configuration::from_parameters(parameters);

        if let Some(file) = config.get::<String>("config") {
            let config_file: Configuration = Configuration::read(&file)?;
            config.values.extend(config_file.values);
        }

        Ok(config)
    }

    /// Reads arguments from command line and converts it to a Configuration struct
    ///
    /// It's the same as 'from_parameters_and_read' but takes the arguments from
    /// command line automatically
    pub fn from_argv() -> io::Result<Self> {
        let args: Vec<String> = args().collect();
        let parameters: Vec<&str> = args.iter().map(|s| s.as_str()).collect();

        Configuration::from_parameters_and_read(&parameters[1..])
    }
}

#[cfg(test)]
mod tests {
    use crate::configuration::Configuration;

    #[test]
    fn parse_value() {
        let value: String = Configuration::parse_value("\"hello\"");
        assert_eq!(value, "hello");
    }

    #[test]
    fn parse() {
        let text: &str = "key1=value1\nkey2=\"value2\"";
        let config: Configuration = Configuration::parse(text);

        assert_eq!(config.get::<String>("key1"), Some("value1".to_string()));
        assert_eq!(config.get::<String>("key2"), Some("value2".to_string()));
    }

    #[test]
    fn read() {
        let text: &str = "key1=value1\nkey2=\"value2\"";
        std::fs::write("config.txt", text).unwrap();

        let config: Configuration = Configuration::read("config.txt").unwrap();

        assert_eq!(config.get::<String>("key1"), Some("value1".to_string()));
        assert_eq!(config.get::<String>("key2"), Some("value2".to_string()));

        std::fs::remove_file("config.txt").unwrap();
    }

    #[test]
    fn set() {
        let mut config: Configuration = Configuration::new();
        config.set("key1", "value1");

        assert_eq!(config.get::<String>("key1"), Some("value1".to_string()));
    }

    #[test]
    fn get() {
        let mut config: Configuration = Configuration::new();
        config.set("key1", "value1");

        assert_eq!(config.get::<String>("key1"), Some("value1".to_string()));
        assert_eq!(config.get::<i32>("key1"), None);
    }

    #[test]
    fn get_bool() {
        let mut config: Configuration = Configuration::new();
        config.set("key1", "true");

        assert_eq!(config.get::<bool>("key1"), Some(true));
    }

    #[test]
    fn get_float() {
        let mut config: Configuration = Configuration::new();
        config.set("key1", "5.12");

        assert_eq!(config.get::<f32>("key1"), Some(5.12));
    }

    #[test]
    fn from_parameters() {
        let args: &[&str; 2] = &["key1=value1", "key2=value2"];
        let config: Configuration = Configuration::from_parameters(args);

        assert_eq!(config.get::<String>("key1"), Some("value1".to_string()));
        assert_eq!(config.get::<String>("key2"), Some("value2".to_string()));
    }
    
    /* 
    #[test]
    fn from_parameters_and_read() {
        std::fs::write("/tmp/rust.config.test.txt", "key1=value1\nkey2=\"value2\"").unwrap();

        let args: &[&str; 2] = &["config=/tmp/rust.config.test.txt", "key3=value3"];
        let config: Configuration = Configuration::from_parameters_and_read(args).unwrap();

        assert_eq!(config.get::<String>("key1"), Some("value1".to_string()));
        assert_eq!(config.get::<String>("key2"), Some("value2".to_string()));
        assert_eq!(config.get::<String>("key3"), Some("value3".to_string()));

        std::fs::remove_file("/tmp/rust.config.test.txt").unwrap();
    }
    */
}
