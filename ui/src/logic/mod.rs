use std::{
    io,
    sync::{mpsc::{Receiver, Sender}, Arc},
    thread, time::Duration,
};

use client::client::Client;
use lib::configuration::Configuration;

use self::{command::Command, state::State};

pub mod command;
pub mod state;

pub struct System {
    pub state: State,
    pub configuration: Arc<Configuration>,
    send_state: Sender<State>,
    receive_command: Receiver<Command>,
}

pub fn try_to_initialize_system(
    receive_command: Receiver<Command>,
    send_state: Sender<State>,
) -> io::Result<()> {
    let state = State::new_airports_origin();

    let configuration: Configuration = Configuration::from_argv()?;
    let mut system: System = System::new(state, configuration, receive_command, send_state);

    system.initialize()?;

    Ok(())
}

impl System {
    pub fn new(
        state: State,
        configuration: Configuration,
        receive_command: Receiver<Command>,
        send_state: Sender<State>,
    ) -> Self {
        Self {
            state,
            configuration: Arc::new(configuration),
            receive_command,
            send_state,
        }
    }

    pub fn initialize(&mut self) -> io::Result<()> {
        loop {
            if !self.state.connected {
                if let Ok(Command::Configure(config)) = self.receive_command.try_recv() {
                    self.configuration = config.into();

                    if let Err(e) = self.start() {
                        eprintln!("Error connecting to the system: {}", e);
                        self.state.error_message = Some(format!("{}", e));
                        self.update_ui_state();
                        thread::sleep(Duration::from_secs(1));
                    }
                }

                continue;
            }

            if let Err(e) = self.start() {
                eprintln!("Error in main thread: {}", e);
                self.state.error_message = Some(format!("{}", e));
                thread::sleep(Duration::from_secs(1));
            }
        }
    }

    fn connect(configuration: Arc<Configuration>) -> io::Result<()> {
        let port: u16 = configuration.get::<u16>("port").unwrap_or(8002);

        let user: Option<String> = configuration.get::<String>("user");
        let pass: Option<String> = configuration.get::<String>("password");

        if user.is_some() || pass.is_some() {
            Client::connect_with_user_and_pass(&port, user, pass)?;
        } else {
            Client::connect(&port)?;
        }

        Ok(())
    }

    fn start(&mut self) -> io::Result<()> {
        let configuration: Arc<Configuration> = Arc::clone(&self.configuration);

        thread::spawn(move || -> io::Result<()> {
            Self::connect(configuration)?;

            Ok(())
        });

        self.state.connected = true;
        self.state.error_message = None;

        loop {
            self.cycle()?;
        }
    }

    fn cycle(&mut self) -> io::Result<()> {
        self.read_planes()?;
        self.read_airports()?;
        self.read_commands()?;

        std::thread::sleep(std::time::Duration::from_millis(5));

        Ok(())
    }

    fn read_planes(
        &mut self,
    ) -> io::Result<()> {
        self.update_ui_state();

        Ok(())
    }

    fn read_airports(
        &mut self,
    ) -> io::Result<()> {

        self.update_ui_state();

        Ok(())
    }

    fn read_commands(
        &mut self,
    ) -> io::Result<()> {
        while let Ok(command) = self.receive_command.try_recv() {
            match command {
                Command::NewPlane(_plane) => {
                    self.update_ui_state()
                }

                Command::NewAirport(_airport) => {
                    self.update_ui_state()
                }
                _ => {}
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

pub fn start_logic_thread(receive_command: Receiver<Command>, send_state: Sender<State>) {
    thread::spawn(move || start(receive_command, send_state));
}

pub fn start(receive_command: Receiver<Command>, send_state: Sender<State>) {
    let mut state: State = State::new_airports_origin();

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
                Command::NewPlane(_plane) => {
                    let _ = send_state.send(state.clone());
                }
                Command::NewAirport(_airport) => {
                    let _ = send_state.send(state.clone());
                }
                _ => {}
            }
        }
    }
}
