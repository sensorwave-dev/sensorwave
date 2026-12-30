# Arnés de pruebas de datos largos por CoAP

Levanta el middleware real (servidor CoAP, MQTT y HTTP), un suscriptor y un
publicador MQTT de referencia, y una API HTTP de control. Sirve para verificar
que un cliente envía y recibe por CoAP mensajes de 100 B hasta el límite del
middleware (65536 B de payload) y que rechaza 65537 B.

Puertos por defecto: CoAP 15683, MQTT 11883, HTTP 18080, control 18090
(`-coap`, `-mqtt`, `-http`, `-control`).
`-inactividad` fija `Config.InactividadCoAP` del middleware (por defecto 120 s): el
servidor le hace ping a un dispositivo que pasa un cuarto de ese tiempo sin
enviar nada, y lo da por muerto (cierra su conexión y borra sus
observaciones) si no responde en ese tiempo. `-maxage` fija `Config.MaxAgeCoAP`, el Max-Age de
las notificaciones (por defecto 60 s), que marca cuándo se vuelven a registrar
los clientes.

Para probar el reinicio del servidor: levantar el arnés con `-maxage 3s`,
suscribir el cliente, matar el arnés y volver a levantarlo; antes de ~20 s el
cliente se vuelve a registrar solo y recibe lo que se publique.

API de control:
- `GET /recibido?topico=T&espera_ms=W`: si llegó al middleware un mensaje en T
  (espera hasta W ms) → `{"llego", "largo", "ok"}`; `ok` compara con el payload
  esperado.
- `GET /publicar?topico=T&n=N&qos=Q`: el publicador de referencia publica N bytes
  en T.

Payload determinístico de n bytes: `p[i] = 'a' + (i*31 + n) % 26` (el mismo en
Go, C y Python). Tópicos: `grandes/<cliente>/<tx|rx>/<n>/<qos>`.

Con `-seguro`, el servidor exige seguridad (docs/formato-seguridad.md). El
cliente a probar es el dispositivo `prueba`, con permiso en `grandes/#`, y su
clave son los bytes 0 a 31. Solo para pruebas: esa clave es pública.

## Cliente Go

    go run ./cmd/arnes-pruebas -go
    go run ./cmd/arnes-pruebas -go -seguro

## Cliente MicroPython (en la PC, con CPython)

    go run ./cmd/arnes-pruebas &
    cd ../sensorwave-micropython
    ARNES_CONTROL=http://127.0.0.1:18090 ARNES_COAP=15683 python3 -B test/host/test_coap_grandes.py

## Cliente ESP-IDF (en QEMU, con Ethernet emulada)

    python $IDF_PATH/tools/idf_tools.py install qemu-xtensa   # una sola vez
    go run ./cmd/arnes-pruebas &
    cd ../sensorwave-esp-idf
    idf.py -DBUILD_COAP_GRANDES_APP=ON -B build-qemu \
           -DSDKCONFIG=build-qemu/sdkconfig \
           -DSDKCONFIG_DEFAULTS="sdkconfig.defaults;test_coap_grandes/sdkconfig.qemu" \
           build qemu

La app escribe una línea `RESULTADO …` por caso y termina con `FIN_PRUEBA fallas=N`.
Con `-DSW_QUIETO_S=40`, al final se queda 40 s sin tráfico de la aplicación y
verifica que sigue suscripta. Si mientras tanto se reinicia el arnés (con
`-maxage 3s`), la observación se recupera por el re-registro.
Desde QEMU, el host es 10.0.2.2. En una placa con Ethernet, pasar
`-DSW_ARNES_HOST=<ip de la PC>`.

Con el mismo arnés, `test_callbacks/ejecutar_qemu.sh` prueba el uso del cliente
desde sus callbacks (un caso por arranque del emulador).
