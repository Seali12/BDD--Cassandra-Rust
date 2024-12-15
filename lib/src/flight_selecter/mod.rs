//! Module for selecting flights to monitor from a file and sending queries to the node
use crate::{crypto::encrypt_message, threadpool::ThreadPool};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Seek, SeekFrom, Write},
    net::TcpStream,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    thread,
    time::Duration,
};

// Struct that contains a thread_pool and a reader of the file
pub struct FlightSelecter {
    thread_pool: Arc<ThreadPool>,
    flights_reader: Arc<Mutex<BufReader<File>>>,
}

impl FlightSelecter {
    /// Read a file and create a FlightSelecter instance with pool_size
    /// each thread from the pool will send a query to the node
    pub fn new(pool_size: usize) -> io::Result<Self> {
        let flights_path: PathBuf = PathBuf::from("../files/seguimientoVuelos.txt");

        if !flights_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Could not find seguimientoVuelos.txt",
            ));
        }

        let flights_file: File = File::open(flights_path)?;

        Ok(FlightSelecter {
            thread_pool: Arc::new(ThreadPool::new(pool_size)),
            flights_reader: Arc::new(Mutex::new(BufReader::new(flights_file))),
        })
    }

    fn read_next_flight(reader: &Arc<Mutex<BufReader<File>>>) -> io::Result<Option<String>> {
        let mut line: String = String::new();
        let mut reader_guard: MutexGuard<'_, BufReader<File>> = reader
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

    fn send_query(query: String, port_client: String) {
        if let Ok(mut stream) = TcpStream::connect(port_client) {
            let encrypted_query: Vec<u8> = encrypt_message(query.as_str());

            if let Err(e) = stream.write_all(&encrypted_query) {
                eprintln!("Error sending query: {}", e);
            }

            if let Err(e) = stream.flush() {
                eprintln!("Error flushing stream: {}", e);
            }
        }
    }
    /// Starts continuous flight position select by generating a select query that requieres the data.
    pub fn start_periodic_queries(&self, port_client: String) {
        let flights_reader: Arc<Mutex<BufReader<File>>> = Arc::clone(&self.flights_reader);
        let thread_pool: Arc<ThreadPool> = Arc::clone(&self.thread_pool);

        thread::spawn(move || loop {
            let port_client = port_client.clone();

            if let Ok(Some(flight)) = Self::read_next_flight(&flights_reader) {
                let query: String = format!(
                    "SELECT * FROM seguimientoVuelos WHERE flight_number = '{}'",
                    flight
                );
                println!("ENVIAR LA QUERY {}", query);
                let query_clone: String = query.clone();

                let _ = thread_pool.execute(move || {
                    Self::send_query(query_clone, port_client);
                });
            }
            thread::sleep(Duration::from_secs(1));
        });
    }

    /// This function acquires a lock on the internal `flights_reader` to ensure
    /// thread-safe access, and performs any necessary operations to reset the
    /// positions of the associated files
    pub fn reset_file_position(&self) -> io::Result<()> {
        let _lock: MutexGuard<'_, BufReader<File>> = self
            .flights_reader
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        Ok(())
    }
}

/// This function create a new FlightSelecter with 7
/// threads as a threadpool, then execute the periodic
/// selects to consume data
pub fn start_flight_selects(port_client: String) -> io::Result<()> {
    let selecter: FlightSelecter = FlightSelecter::new(7)?;
    selecter.start_periodic_queries(port_client);

    Ok(())
}
