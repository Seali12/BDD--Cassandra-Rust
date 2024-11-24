use std::sync::mpsc::Sender;

use lib::configuration::Configuration;

use crate::{airport::Airport, plane::Plane};

pub enum Command {
    NewPlane(Plane),
    NewAirport(Airport),
    Configure(Configuration),
}
impl Command {
    fn send(channel: &Sender<Self>, command: Self) {
        let _ = channel.send(command);
    }

    pub fn new_plane(channel: &Sender<Self>, plane: Plane) {
        Self::send(channel, Command::NewPlane(plane));
    }

    pub fn new_airport(channel: &Sender<Self>, airport: Airport) {
        Self::send(channel, Command::NewAirport(airport));
    }

    pub fn configure(channel: &Sender<Command>, configuration: Configuration) {
        Self::send(channel, Command::Configure(configuration));
    }
}
