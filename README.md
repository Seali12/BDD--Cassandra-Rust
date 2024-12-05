# Taller de Programacion {Mani Manito}

## Integrantes
- Lisandro Bachur
- Ignacio Cabaleiro
- Lucas Nahuel Vilas
- Rodolfo Albornoz

## Como usar 

A continuacion se detallan los pasos para compilar y ejecutar el programa.

### Compilacion

### Como correr
Para el cliente:

*Sin autenticación: Desde la carpeta del cliente (client), correr cargo run direccion_ip puerto
*Con autenticación: Desde la carpeta del cliente (client), correr cargo run direccion_ip puerto usuario contraseña

En ambos casos, el último digito del puerto debe corresponderse con el id del nodo al que se conecta

Para el nodo:

*Sin autenticación: Desde la carpeta del nodo (node), correr cargo run node_id=numero_id
*Con autenticación: Desde la carpeta del nodo (node), correr cargo run node_id=numero_id accounts_file=accounts.txt

El id del nodo debe ser un numero entre 1 y 8.

## Como testear
Para el cliente:

*Desde la carpeta del proyecto (24C2-Mani-Manito) correr 'cargo test -- --test-threads=1
'

*Desde la carpeta del cliente (client), correr 'cargo test -- --test-threads=1
'

Para el nodo:

*Desde la carpeta del proyecto (24C2-Mani-Manito) correr 'cargo test -- --test-threads=1
'

*Desde la carpeta del nodo (node), correr 'cargo test -- --test-threads=1
'

Para el lib, desde la carpeta de lib, correr 'cargo test -- --test-threads=1
s'