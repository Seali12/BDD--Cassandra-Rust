# Taller de Programacion {Mani Manito}

## Integrantes
- Lisandro Bachur
- Ignacio Cabaleiro
- Lucas Nahuel Vilas
- Rodolfo Albornoz

## Como usar 

A continuacion se detallan los pasos para compilar y ejecutar el programa.

### Compilación y Ejecución

### Como correr
Para el cliente:
- Sin autenticación: Desde la carpeta del cliente (client), correr `cargo run direccion_ip puerto`
- Con autenticación: Desde la carpeta del cliente (client), correr `cargo run direccion_ip puerto usuario contraseña`

En ambos casos, el último dígito del puerto debe corresponderse con el id del nodo al que se conecta.

Para el nodo:
- Sin autenticación: Desde la carpeta del nodo (node), correr `cargo run node_id=numero_id`
- Con autenticación: Desde la carpeta del nodo (node), correr `cargo run node_id=numero_id accounts_file=accounts.txt`

Para así cargar el archivo con las cuentas válidas para el ingreso.
El id del nodo debe ser un número entre 1 y 8.

## Como testear
Para el proyecto:
- Desde la carpeta del proyecto (24C2-Mani-Manito) correr `cargo test -- --test-threads=1`

Para el cliente:
- Desde la carpeta del cliente (client), correr `cargo test -- --test-threads=1`

Para el nodo:
- Desde la carpeta del nodo (node) correr `cargo test -- --test-threads=1`
