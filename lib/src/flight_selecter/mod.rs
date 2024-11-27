//! Module for selecting flights to monitor from a file and sending queries to the node

use crate::crypto::encrypt_message;
use crate::threadpool::ThreadPool;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

// Struct that contains a thread_pool and a reader of the file
pub struct FlightSelecter {
    thread_pool: Arc<ThreadPool>,
    flights_reader: Arc<Mutex<BufReader<File>>>,
}

impl FlightSelecter {
    /// Read a file and create a FlightSelecter instance with pool_size
    /// each thread from the pool will send a query to the node
    pub fn new(pool_size: usize) -> io::Result<Self> {
        let flights_path = PathBuf::from("../files/seguimientoVuelos.txt");
        if !flights_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Could not find seguimientoVuelos.txt",
            ));
        }

        let flights_file = File::open(flights_path)?;

        Ok(FlightSelecter {
            thread_pool: Arc::new(ThreadPool::new(pool_size)),
            flights_reader: Arc::new(Mutex::new(BufReader::new(flights_file))),
        })
    }

    fn read_next_flight(reader: &Arc<Mutex<BufReader<File>>>) -> io::Result<Option<String>> {
        let mut line = String::new();
        let mut reader_guard = reader
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        match reader_guard.read_line(&mut line) {
            Ok(0) => {
                // Si llegamos al final del archivo, volvemos al inicio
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

    fn send_query(query: String) {
        if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
            let encrypted_query = encrypt_message(query.as_str());

            if let Err(e) = stream.write_all(&encrypted_query) {
                eprintln!("Error sending query: {}", e);
            }
            if let Err(e) = stream.flush() {
                eprintln!("Error flushing stream: {}", e);
            }
        }
    }

    /// Initiates continuous monitoring of flights by sending periodic queries. Part of tracking system.
    pub fn start_periodic_queries(&self) {
        let flights_reader = Arc::clone(&self.flights_reader);
        let thread_pool = Arc::clone(&self.thread_pool);

        thread::spawn(move || loop {
            if let Ok(Some(flight)) = Self::read_next_flight(&flights_reader) {
                let query = format!(
                    "SELECT * FROM seguimientoVuelos WHERE flight_number = '{}'",
                    flight
                );

                let query_clone = query.clone();
                let _ = thread_pool.execute(move || {
                    Self::send_query(query_clone);
                });
            }
            thread::sleep(Duration::from_secs(2));
        });
    }

    /// Resets the flight reader to the beginning of the file. Used for cyclic reading.
    pub fn reset_file_position(&self) -> io::Result<()> {
        self.flights_reader
            .lock()
            .unwrap()
            .seek(SeekFrom::Start(0))?;
        Ok(())
    }
}

/// Creates and starts a FlightSelecter instance to monitor flight tracking data.
pub fn start_flight_queries() -> io::Result<()> {
    let selecter = FlightSelecter::new(10)?;
    selecter.start_periodic_queries();
    Ok(())
}
