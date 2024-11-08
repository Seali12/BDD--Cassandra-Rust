pub enum ConsistencyLevel {
    Strong,
    Weak,
}

pub fn get_consistency_level(table_name: &str) -> ConsistencyLevel {
    if table_name.contains("estadoVuelos") {
        ConsistencyLevel::Strong
    } else if table_name.contains("seguimientoVuelos") {
        ConsistencyLevel::Weak
    } else {
        ConsistencyLevel::Strong
    }
}
