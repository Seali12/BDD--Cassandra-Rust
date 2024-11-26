//! Module for the initialization and the logic of the system
use std::{
    io,
    sync::mpsc::{Receiver, Sender},
    thread,
};

use self::{command::Command, state::State};

pub mod command;
pub mod state;

/// Struct that contains the state of the system
/// the command to send
/// and the recevie command
pub struct System {
    pub state: State,
    send_state: Sender<State>,
    receive_command: Receiver<Command>,
}

///Initialize the system
/// charges the airports and the planes
/// and starts the main loop
pub fn try_to_initialize_system(
    receive_command: Receiver<Command>,
    send_state: Sender<State>,
) -> io::Result<()> {
    let state = State::new_airports_origin();

    let mut system: System = System::new(state, receive_command, send_state);

    system.initialize()?;

    Ok(())
}

impl System {
    /// Create a new system
    pub fn new(
        state: State,
        receive_command: Receiver<Command>,
        send_state: Sender<State>,
    ) -> Self {
        Self {
            state,
            receive_command,
            send_state,
        }
    }
    /// Initialize the system
    pub fn initialize(&mut self) -> io::Result<()> {

        loop {
            if let Err(e) = self.start() {
                eprintln!("Error in main thread: {}", e);
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    }

    fn start(&mut self) -> io::Result<()> {
        loop {
            self.cycle(/*&client*/)?;
        }
    }

    fn cycle(&mut self /*, client: &Client*/) -> io::Result<()> {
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

    fn read_commands(
        &mut self,
        //client: &Client
    ) -> io::Result<()> {
        while let Ok(command) = self.receive_command.try_recv() {
            match command {
                Command::NewPlane(_plane) => {
                    //self.state.add_plane(plane);
                    //self.save_planes_to_file();
                    self.update_ui_state()
                }

                Command::NewAirport(_airport) => {
                    //self.state.add_airport(airport);
                    //self.save_planes_to_file();
                    self.update_ui_state()
                }
            }
        }
        Ok(())
    }
    fn update_ui_state(&self) {
        let _ = self.send_state.send(self.state.clone()).map_err(|e| {
            io::Error::new(
                io::ErrorKind::Other,
                format!("Error sending state to interface: {}", e),
            )
        });
    }
}

/// Spawn a new thread for the logic
pub fn start_logic_thread(receive_command: Receiver<Command>, send_state: Sender<State>) {
    thread::spawn(move || start(receive_command, send_state));
}

/// Initialize the conecction with the interface
pub fn start(receive_command: Receiver<Command>, send_state: Sender<State>) {
    //let mut state: State = State::new();
    //let mut state: State = State::new_airports_origin();
    let mut state: State = State::new_airports_origin();

    loop {
        if let Err(e) = start_connection(&mut state, &receive_command, &send_state) {
            println!("Error: {}", e);
        }
    }
}

/// Start the connection with the interface and send the commands
pub fn start_connection(
    state: &mut State,
    receive_command: &Receiver<Command>,
    send_state: &Sender<State>,
) -> Result<(), String> {
    loop {
        if let Ok(command) = receive_command.try_recv() {
            match command {
                Command::NewPlane(_plane) => {
                    //state.add_plane(plane);
                    let _ = send_state.send(state.clone());
                }
                Command::NewAirport(_airport) => {
                    //state.add_airport(airport);
                    let _ = send_state.send(state.clone());
                }
            }
        }
    }
}
