"Hola, vamos a empezar la Practica 3 (Release 2 de Water Management) a partir de lo que entregamos en la P2. Te paso el enunciado de la Release 2 y la estructura del repo. Como nos repartimos el trabajo entre Antonio y yo para no pisarnos y que los dos trabajemos en todo"

"Estamos cerrando decisiones.txt antes de picar codigo. Que ves mejor para el Front, yo creo que sería mejor directamente en Flask sin JS para tener todo en Python, no? Y en AWS seguimos con dos instancias t3.micro separando Kafka o lo metemos todo en una?"

"Si WM_Central, WM_Registry y API_Central van en contenedores distintos pero comparten el mismo archivo wm_central.db en un volumen Docker, no nos va a saltar database is locked? Como configuramos SQLite WAL y Gunicorn para que no pete?"

"Cómo puedo hacer que la API KEY de OpenWeather la pille de una variable de entorno para asi evitar subirla a GitHub?"

"Para conseguir que la base de datos se actualice sin dividirla cómo podria hacerlo?"

"Como tendria que ser el script certs/gen_cert.py en Python con cryptography para generar un certificado autofirmado que funcione bien con la IP publica de AWS y sin poner verify=False en requests ni en ssl? Me suena que OpenSSL 3 en Python 3.12 es bastante estricto con el SAN y las extensiones"

"Explicame como funcionan los API REST y cómo podría implementarlo en el código con python"

"Ayudame a montar WM_Registry con Flask sobre HTTPS en el puerto 5001 (alta, baja, consulta, actualizar ubicacion y verificar token). Que sea seguro: tokens randoms, guardar solo el hash en SQLite, caducidad configurable con TOKEN_TTL_S y que nadie pueda sobrescribir una WS ya registrada"

"Vale, ahora necesito el cliente HTTPS para WM_WS_M (registry_client.py) y adaptar el menu del Monitor para dar de alta, dar de baja, verificar, cambiar ubicacion y conectar a Central. El token se tiene que guardar en .token_<WS_ID> con permisos 0600 para no perderlo si reinicio el Monitor."

"Cuando una WS se da de baja en WM_Registry o cuando WM_W manda una alerta climatica a API_Central, como avisamos en caliente a WM_Central? Habiamos pensado un servidor HTTP interno en el puerto 5051 solo dentro de la red privada de Docker, sin abrirlo en AWS. Como lo ves?"

"Pasame la logica en WM_Central para reaccionar a las alertas de clima: si la WS esta libre pasa a FUERA_DE_SERVICIO con motivo CLIMA, pero si esta regando tiene que terminar el riego normal y bloquearse justo al acabar. Y cuando se cancele la alerta, que no desbloquee si el bloqueo era MANUAL o por clave revocada"

"Para el cifrado simetrico de los mensajes de Kafka entre WM_Central y WM_WS_E, que algoritmo me recomiendas que sea facil de justificar en la memoria: AES-CBC + HMAC, Fernet o AES-256-GCM? Explicame pros y contras y como montar el sobre JSON para que cada WS tenga su clave unica y no puedan suplantarse"

"Ya tengo el socket TLS en :5050 con AUTH#id#token devolviendo la clave AES-256 y el cifrado AES-256-GCM en Kafka. Como hacemos el boton de Restaurar claves en el panel de Central y la opcion 5 en el Engine para simular una clave desincronizada y que salgan los mensajes de error y recuperacion que pide la guia?"

"Para WM_W, el enunciado dice que consulte OpenWeather cada 4 segundos, pero el plan gratuito tiene limite de peticiones por minuto. Podemos mantener el bucle cada 4 segundos con una cache TTL por ciudad y deduplicando ciudades? Ademas necesito poder cambiar ciudades en caliente desde menu o fichero sin reiniciar nada."

"Estamos montando API_Central y el Front en Flask + Jinja2. Que endpoints necesita el Front para enseñar estaciones (con registro, caducidad de token y si tiene clave, pero sin filtrar nunca secretos), riegos, operarios, alertas, clima actual y la tabla de auditoria?"

"Si Central se esta reiniciando justo cuando API_Central manda el POST a /internal/alerta-clima se perderia el aviso. Como hacemos un hilo de reconciliacion periodica (weather_sync.py) que revise alertas_clima contra stations sin duplicar eventos de auditoria?"

"Me da error al levantar compose.yml en AWS Central-WM porque intenta arrancar el broker local de Kafka y en el Mac el puerto 5000 choca con AirPlay. Como dejamos el compose.yml y el workflow de GitHub Actions para subir las 7 imagenes a Docker Hub?"

"Revisa todo el codigo actual del repo contra cada fila de la Guia de correccion de la Release 2 y dime sin suavizar que huecos nos faltan antes de la prueba del miercoles en clase."

"Vale, resuelve esos huecos que has detectado: que el error de OpenWeather no disponible llegue hasta la consola de Central y el banner del Front, que WM_FO mande su IP real para audit_logs, que se auditen los riegos denegados (IRRIGATION_DENIED) y que al dar de baja una WS se limpie tambien clima_actual"

"Ya hemos probado todo en clase en AWS + 2 PCs del laboratorio. Ahora necesito un guion ordenado para hacer hoy todas las comprobaciones de la Guia de correccion en AWS y sacar exactamente las capturas que hacen falta para la memoria."

"En la prueba de resiliencia, despues de revocar claves con Restaurar claves y re-autenticar WS-01 con la opcion 5, el Front me la muestra ACTIVADA pero al pedir un riego dice Estacion fuera de servicio. Mira que ha pasado"

"Una cosa, los comandos de docker run en Windows en el laboratorio son bastante largos. Como harias un script pequeño (lab.ps1 / lab.sh) para lanzar monitores, engines, FO y WM_W rapido en la defensa sin equivocarnos?"

"Explicame como funciona Postman y dime como podría hacer las pruebas en el para ver el correcto funcionamiento del API REST"

"Ayudame a completar y arreglar la memoria en Google Docs manteniendo Arial, color negro y los mismos encabezados, y generar y insertar el diagrama de arquitectura, y dejar preparado el README.md"