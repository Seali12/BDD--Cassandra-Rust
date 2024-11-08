use crate::threadpool::ThreadPool;
use rand::Rng;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{env, thread};

pub struct FlightUpdater {
    thread_pool: Arc<ThreadPool>,
    flights_reader: Arc<Mutex<BufReader<File>>>,
}

impl FlightUpdater {
    pub fn new(pool_size: usize) -> io::Result<Self> {
        let mut current_dir = env::current_dir()?;

        while !current_dir.join("seguimientoVuelos.txt").exists() {
            if !current_dir.pop() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "Could not find seguimientoVuelos.txt",
                ));
            }
        }

        let flights_path = current_dir.join("seguimientoVuelos.txt");
        let flights_file = File::open(flights_path)?;

        Ok(FlightUpdater {
            thread_pool: Arc::new(ThreadPool::new(pool_size)),
            flights_reader: Arc::new(Mutex::new(BufReader::new(flights_file))),
        })
    }

    fn generate_flight_data() -> (i32, i32, f64, f64) {
        let mut rng = rand::thread_rng();
        let fuel = rng.gen_range(0..100);
        let speed = rng.gen_range(500..900);
        let lat = rng.gen_range(-90.0..90.0);
        let lon = rng.gen_range(-180.0..180.0);
        (fuel, speed, lat, lon)
    }

    fn send_update_query(query: String) {
        if let Ok(mut stream) = TcpStream::connect("127.0.0.1:8999") {
            if let Err(e) = writeln!(stream, "{}", query) {
                eprintln!("Error sending query: {}", e);
            }
        }
    }

    fn read_next_airport(reader: &Arc<Mutex<BufReader<File>>>) -> io::Result<Option<String>> {
        let mut line = String::new();
        let mut reader_guard = reader.lock().unwrap();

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

    pub fn start_periodic_updates(&self) {
        let flights_reader = Arc::clone(&self.flights_reader);
        let thread_pool = Arc::clone(&self.thread_pool); // Clonar el Arc del thread_pool

        thread::spawn(move || {
            loop {
                let (fuel, speed, lat, lon) = Self::generate_flight_data();

                // Leer y actualizar por origen
                if let Ok(Some(flight)) = Self::read_next_airport(&flights_reader) {
                    let update_query = format!(
                        "UPDATE seguimientoVuelos SET fuel={}, speed={}, coordenates='{}:{}' WHERE flight_number= '{}';",
                        fuel, speed, lat, lon, flight
                    );

                    let update_query_clone = update_query.clone();
                    thread_pool.execute(move || {
                        Self::send_update_query(update_query_clone);
                    });
                }
                thread::sleep(Duration::from_secs(1));
            }
        });
    }

    // Método para reiniciar la lectura desde el principio de los archivos
    pub fn reset_file_positions(&self) -> io::Result<()> {
        self.flights_reader
            .lock()
            .unwrap()
            .seek(SeekFrom::Start(0))?;
        Ok(())
    }
}

pub fn start_flight_updates() -> io::Result<()> {
    let updater = FlightUpdater::new(4)?;
    updater.start_periodic_updates();
    Ok(())
}

// Implementación para manejo de errores más detallado
impl FlightUpdater {
    pub fn check_files_exist() -> io::Result<bool> {
        let flights_exists = File::open("flights.txt").is_ok();
        Ok(flights_exists)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::write;

    #[test]
    fn test_file_reading() -> io::Result<()> {
        // Crear archivo de prueba
        write("test_airports.txt", "Airport1\nAirport2\nAirport3\n")?;

        let file = File::open("test_airports.txt")?;
        let reader = Arc::new(Mutex::new(BufReader::new(file)));

        // Leer todas las líneas y verificar que vuelve al principio
        let mut airports = Vec::new();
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
