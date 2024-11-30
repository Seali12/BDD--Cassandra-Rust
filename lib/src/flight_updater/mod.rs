//! Module for managing flight tracking updates using a thread pool and file reader for concurrent processing
use crate::account::add_user_and_password_if_existent;
use crate::crypto::frame_to_string;
use crate::protocols::native_protocol::OpCode;
use crate::{crypto::encrypt_message, protocols::native_protocol::Frame, threadpool::ThreadPool};
use rand::Rng;

use std::{
    fs::File,
    io::{self, BufRead, BufReader, Seek, SeekFrom, Write},
    net::TcpStream,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    thread,
    time::Duration,
};

/// Manages flight tracking updates using a thread pool and file reader for concurrent processing.
pub struct FlightUpdater {
    thread_pool: Arc<ThreadPool>,
    flights_reader: Arc<Mutex<BufReader<File>>>,
}

impl FlightUpdater {
    /// Creates new instance with specified thread pool size for update processing.
    pub fn new(pool_size: usize) -> io::Result<Self> {
        let flights_path: PathBuf = PathBuf::from("../files/seguimientoVuelos.txt");

        if !flights_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Could not find seguimientoVuelos.txt",
            ));
        }
        let flights_file: File = File::open(flights_path)?;

        Ok(FlightUpdater {
            thread_pool: Arc::new(ThreadPool::new(pool_size)),
            flights_reader: Arc::new(Mutex::new(BufReader::new(flights_file))),
        })
    }

    fn generate_flight_data() -> (i32, i32, f64, f64) {
        let mut rng: rand::prelude::ThreadRng = rand::thread_rng();
        let fuel: i32 = rng.gen_range(0..100);
        let speed: i32 = rng.gen_range(500..900);
        let lat: f64 = rng.gen_range(-90.0..90.0);
        let lon: f64 = rng.gen_range(-180.0..180.0);

        (fuel, speed, lat, lon)
    }

    fn send_update_query(query: String) {
        if let Ok(mut stream) = TcpStream::connect("127.0.0.1:8001") {
            let encrypted_query: Vec<u8> = encrypt_message(query.as_str());
            if let Err(e) = stream.write_all(&encrypted_query) {
                eprintln!("Error sending query: {}", e);
            }

            if let Err(e) = stream.flush() {
                eprintln!("Error flushing stream: {}", e);
            }
        }
    }

    fn read_next_airport(reader: &Arc<Mutex<BufReader<File>>>) -> io::Result<Option<String>> {
        let mut line: String = String::new();

        let mut reader_guard: MutexGuard<'_, BufReader<File>> = reader
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        match reader_guard.read_line(&mut line) {
            Ok(0) => {
                reader_guard.seek(SeekFrom::Start(0))?;

                if reader_guard.read_line(&mut line)? == 0 {
                    return Ok(None);
                }
            }
            Ok(_) => (),
            Err(e) => return Err(e),
        }

        Ok(Some(line.trim().to_string()))
    }

    /// Starts continuous flight position updates by generating random coordinates and sending updates.
    pub fn start_periodic_updates(&self) {
        let flights_reader: Arc<Mutex<BufReader<File>>> = Arc::clone(&self.flights_reader);
        let thread_pool: Arc<ThreadPool> = Arc::clone(&self.thread_pool);
        thread::spawn(move || {
            loop {
                let (fuel, speed, lat, lon) = Self::generate_flight_data();
                // leer y actualizar por origen
                if let Ok(Some(flight)) = Self::read_next_airport(&flights_reader) {
                    let update_query: String = format!(
                        "UPDATE seguimientoVuelos SET fuel={}, speed={}, coordenates='{}:{}' WHERE flight_number= '{}';",
                        fuel, speed, lat, lon, flight
                    );
                    println!("Query updater: {}", update_query);
                    let update_query_clone: String = update_query.clone();
                    let mut body = generate_body(update_query_clone);
                    add_user_and_password_if_existent(
                        &Some("admin".to_string()),
                        &mut body,
                        &Some("admin1234".to_string()),
                    );
                    let frame: Frame = Frame::new(OpCode::Query, body);
                    let frame_str = frame_to_string(&frame);

                    let _ = thread_pool.execute(move || {
                        Self::send_update_query(frame_str);
                    });
                }
                thread::sleep(Duration::from_secs(1));
            }
        });
    }

    /// This function acquires a lock on the internal `flights_reader` to ensure
    /// thread-safe access, and performs any necessary operations to reset the
    /// positions of the associated files
    pub fn reset_file_positions(&self) -> io::Result<()> {
        let _lock: MutexGuard<'_, BufReader<File>> = self
            .flights_reader
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        Ok(())
    }
}

fn generate_body(update_query_clone: String) -> Vec<u8> {
    let mut body: Vec<u8> = Vec::new();
    body.extend_from_slice(&(update_query_clone.len() as i32).to_be_bytes());
    body.extend_from_slice(update_query_clone.as_bytes());
    body.extend_from_slice(&(0x0001u16).to_be_bytes());
    body.push(0);
    body
}

/// This function create a new FlightUpdater with 7
/// threads as a threadpool, then execute the periodic
/// updates to emulate a flight simulator
pub fn start_flight_updates() -> io::Result<()> {
    let updater: FlightUpdater = FlightUpdater::new(7)?;
    updater.start_periodic_updates();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::write;

    #[test]
    fn test_file_reading() -> io::Result<()> {
        write("test_airports.txt", "Airport1\nAirport2\nAirport3\n")?;
        let file: File = File::open("test_airports.txt")?;
        let reader: Arc<Mutex<BufReader<File>>> = Arc::new(Mutex::new(BufReader::new(file)));
        let mut airports: Vec<String> = Vec::new();

        for _ in 0..4 {
            if let Ok(Some(airport)) = FlightUpdater::read_next_airport(&reader) {
                airports.push(airport);
            }
        }
        assert_eq!(
            airports,
            vec!["Airport1", "Airport2", "Airport3", "Airport1"]
        );

        std::fs::remove_file("test_airports.txt")?;

        Ok(())
    }
}
