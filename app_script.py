import yaml

# Lee el número de nodos desde el archivo
config_file = "node/config.txt"
def get_node_count(file_path):
    with open(file_path, "r") as file:
        for line in file:
            if line.startswith("nodes="):
                return int(line.split("=")[1].strip())
    raise ValueError("No se encontró la configuración de 'nodes' en el archivo.")

def generate_docker_compose(node_count):
    # Estructura base del docker-compose
    docker_compose = {
        "services": {},
        "networks": {
            "node_network": {
                "name": "node_network",
                "driver": "bridge"
            }
        }
    }

    # Configuración específica para node1
    docker_compose["services"]["node1"] = {
        "build": {
            "context": ".",
            "dockerfile": "Dockerfile"
        },
        "command": "sh -c \"sleep 10 && cargo run -- node_id=1 accounts_file=accounts.txt config=config.txt\"",
        "container_name": "node1",
        "depends_on": [f"node{i}" for i in range(2, node_count + 1)],
        "networks": ["node_network"],
        "ports": ["8081:8000"],
        "volumes": [
            "./node/accounts.txt:/app/node/accounts.txt",
            "./node/config.txt:/app/node/config.txt",
            "./node/tablas:/app/node/tablas",
            "./files:/app/files",
            "./node/initial_data.txt:/app/node/initial_data.txt",
            "./node/queries.txt:/app/node/queries.txt",
            "./node/log.txt:/app/node/log.txt"
        ]
    }

    # Generar nodos adicionales
    for i in range(2, node_count + 1):
        node_name = f"node{i}"
        docker_compose["services"][node_name] = {
            "build": {
                "context": ".",
                "dockerfile": "Dockerfile"
            },
            "command": f"cargo run -- node_id={i} accounts_file=accounts.txt config=config.txt",
            "container_name": node_name,
            "networks": ["node_network"],
            "ports": [f"80{80 + i}:8000"],
            "volumes": [
                "./node/accounts.txt:/app/node/accounts.txt",
                "./node/config.txt:/app/node/config.txt",
                "./node/tablas:/app/node/tablas",
                "./files:/app/files",
                "./node/queries.txt:/app/node/queries.txt"
            ]
        }

    # Agregar cliente
    docker_compose["services"]["client1"] = {
        "build": {
            "context": ".",
            "dockerfile": "Dockerfile.client"
        },
        "command": "sh -c \"sleep 10 && cargo run node1 8000 admin admin1234\"",
        "container_name": "client1",
        "depends_on": ["node1"],
        "networks": ["node_network"],
        "volumes": [
            "./node/accounts.txt:/app/node/accounts.txt",
            "./files/seguimientoVuelos.txt:/app/files/seguimientoVuelos.txt",
            "./node/config.txt:/app/node/config.txt"
        ]
    }

    return docker_compose

# Generar el archivo docker-compose.yml
def save_docker_compose(file_path, compose_content):
    with open(file_path, "w") as file:
        yaml.dump(compose_content, file, default_flow_style=False)

if __name__ == "__main__":
    try:
        node_count = get_node_count(config_file)
        docker_compose = generate_docker_compose(node_count)
        save_docker_compose("docker-compose.yml", docker_compose)
        print(f"docker-compose.yml generado exitosamente con {node_count} nodos.")
    except Exception as e:
        print(f"Error: {e}")
