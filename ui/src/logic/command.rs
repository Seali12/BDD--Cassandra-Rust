//! Module that contains the command enum from the UI
use std::sync::mpsc::Sender;

use crate::{airport::Airport, plane::Plane};
/// Enum that contains the commands
pub enum Command {
    NewPlane(Plane),
    NewAirport(Airport),
}
impl Command {
    fn send(channel: &Sender<Self>, command: Self) {
        let _ = channel.send(command);
    }

    ///send a new plane command
    pub fn new_plane(channel: &Sender<Self>, plane: Plane) {
        Self::send(channel, Command::NewPlane(plane));
    }
    /// send a new_airport command
    pub fn new_airport(channel: &Sender<Self>, airport: Airport) {
        Self::send(channel, Command::NewAirport(airport));
    }
}
