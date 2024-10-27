use std::{
    sync::mpsc::{Sender, Receiver},
    thread, io,
};

use crate::{plane::Plane, airport::Airport};

use self::{state::State, command::Command};

use client::client::{Client, client_run};

pub mod state;
pub mod command;
//PARTE DEL BACK, esto seeria la parte de lciente, se llamarian las funciones de cliente aca
pub struct System {
    pub state: State,
    send_state: Sender<State>,
    receive_command: Receiver<Command>,
}

pub fn try_to_initialize_system(
    receive_command: Receiver<Command>,
    send_state: Sender<State>,
) -> io::Result<()> {
    let state: State = State::new();

    let mut system: System = System::new(state, receive_command, send_state);

    system.initialize()?;

    Ok(())
}

impl System {
    pub fn new(
        state: State,
        receive_command: Receiver<Command>,
        send_state: Sender<State>,
    ) -> Self {
        Self {
            state,
            receive_command,
            send_state
        }
    }

    pub fn initialize(&mut self) -> io::Result<()> {
        //self.load_airports()?;
        //self.load_planes()?;

        loop {
            if let Err(e) = self.start() {
                eprintln!("Error in main thread: {}", e);
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    }

    fn start(&mut self) -> io::Result<()> {

        let mut client = client_run(8002)?;

        loop {
            self.cycle(/*&client*/)?;
        }
    }

    fn load_planes_to_file(&mut self) -> io::Result<()> {
        /*
        if !std::path::Path::new(file).exists() {
            std::fs::File::create(&file)?;
        }

        let mut planes: Vec<Plane> = load_planes_from_file(&file)?;
        for plane in planes.drain(..) {
            //self.state.add_plane(plane);
        }
        */

        Ok(())
    }

    fn save_planes_to_file(&self) {
        //let planes: Vec<Plane> = self.state.planes();
    }

    fn load_airports_to_file(&mut self) -> io::Result<()> {
        /*
        if !std::path::Path::new(file).exists() {
            std::fs::File::create(&file)?;
        }

        let mut airports: Vec<Airport> = load_airports_from_file(&file)?;
        for airport in airports.drain(..) {
            //self.state.add_airport(airport)?;
        }
        */
        
        Ok(())
    }

    fn save_airports_to_file(&self) {
        //let airports: Vec<Airport> = self.state.airports();
    }

    fn cycle(&mut self/*, client: &Client*/) -> io::Result<()> {
        self.read_planes(/*client*/)?;
        self.read_airports(/*client*/)?;
        self.read_commands(/*client*/)?;

        std::thread::sleep(std::time::Duration::from_millis(5));

        Ok(())
    }

    fn read_planes(
        &mut self,
        //client: &Client,
    ) -> io::Result<()> {
        /*
        for plane in planes {
            self.state.add_plane(plane);
        }
        */

        self.update_ui_state();

        Ok(())
    }

    fn read_airports(
        &mut self,
        //client: &Client,
    ) -> io::Result<()> {
        /*
        for airport in airports {
            self.state.add_airport(airport);
        }
        */

        self.update_ui_state();

        Ok(())
    }

    fn read_commands(&mut self, 
        //client: &Client
    ) -> io::Result<()> {
        while let Ok(command) = self.receive_command.try_recv() {
            match command {
                Command::NewPlane(plane) => {
                    //self.state.add_plane(plane);
                    self.save_planes_to_file();
                    self.update_ui_state()
                }

                Command::NewAirport(airport) => {
                    //self.state.add_airport(airport);
                    self.save_planes_to_file();
                    self.update_ui_state()
                }
            }
        }
        Ok(())
    }
    fn update_ui_state(&self) {
        self.send_state.send(self.state.clone()).map_err(|e| {
            io::Error::new(
                io::ErrorKind::Other,
                format!("Error sending state to interface: {}", e),
            )
        });
    }
}

pub fn start_logic_thread(receive_command: Receiver<Command>, send_state: Sender<State>) {
    thread::spawn(move || start(receive_command, send_state));
}

pub fn start(receive_command: Receiver<Command>, send_state: Sender<State>) {
    let mut state: State = State::new();

    loop {
        if let Err(e) = start_connection(&mut state, &receive_command, &send_state) {
            println!("Error: {}", e);
        }
    }
}

pub fn start_connection(
    state: &mut State,
    receive_command: &Receiver<Command>,
    send_state: &Sender<State>,
) -> Result<(), String> {
    loop {
        if let Ok(command) = receive_command.try_recv() {
            match command {
                Command::NewPlane(plane) => {
                    //state.add_plane(plane);
                    let _ = send_state.send(state.clone());
                },
                Command::NewAirport(airport) => {
                    //state.add_airport(airport);
                    let _ = send_state.send(state.clone());
                }
            }
        }
    }
}