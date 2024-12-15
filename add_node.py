import yaml
import sys

# Ruta del archivo docker-compose.yml
COMPOSE_FILE = "docker-compose.yml"

# Configuración base para un nodo
NODE_TEMPLATE = {
    "build": {
        "context": ".",
        "dockerfile": "Dockerfile"
    },
    "command": "cargo run -- node_id={node_id} accounts_file=accounts.txt config=config.txt",
    "container_name": "node{node_id}",
    "networks": ["node_network"],
    "ports": [],
    "volumes": [
        "./node/accounts.txt:/app/node/accounts.txt",
        "./node/config.txt:/app/node/config.txt",
        "./node/tablas:/app/node/tablas",
        "./files:/app/files",
        "./node/queries.txt:/app/node/queries.txt"
    ]
}

def add_node_to_compose(node_id):
    try:
        with open(COMPOSE_FILE, "r") as f:
            compose_data = yaml.safe_load(f)

        port = 8080 + node_id

        new_node = {key: value.format(node_id=node_id) if isinstance(value, str) else value
                    for key, value in NODE_TEMPLATE.items()}

        new_node["ports"] = [f"{port}:8000"]

        compose_data["services"][f"node{node_id}"] = new_node

        with open(COMPOSE_FILE, "w") as f:
            yaml.dump(compose_data, f, default_flow_style=False)

        print(f"Nodo node{node_id} agregado exitosamente al archivo {COMPOSE_FILE}")

    except FileNotFoundError:
        print(f"Error: No se encontró el archivo {COMPOSE_FILE}")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Uso: python script.py <node_id>")
        sys.exit(1)

    try:
        node_id = int(sys.argv[1])
        add_node_to_compose(node_id)
    except ValueError:
        print("Error: <node_id> debe ser un número entero")
        sys.exit(1)
