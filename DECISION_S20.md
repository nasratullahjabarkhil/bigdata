# Decisión de la sesión 20 — ¿batch o streaming?

Equipo: Nasratullah Jabarkhil.

Los hechos salen de `decision/casos.yaml` del repo del profesor. Son las
mismas 12 aulas y los mismos eventos de ocupación: unos 180 por hora en
día lectivo, así que como mucho unos 4 300 al día. Lo que cambia entre los
dos casos no son los datos, sino **cuándo hace falta la respuesta**.

La pregunta de partida viene de la sesión 19: `temp-stream` no terminaba
nunca. Aquí se decide en qué caso merece la pena tener algo así encendido.

## Caso A · Informe de las ocho (08:00)

- **latencia_util**: horas. El informe se consulta una vez al día, a las
  08:00, y los eventos del día anterior están completos desde la noche.
  Entre el último evento y la consulta hay varias horas de margen.
- **frescura_admitida**: horas. Vale con los datos hasta la noche
  anterior; el informe no necesita los eventos de esa misma mañana.
- **decision**: un job batch nocturno, como `spark/job_01.py`: arranca a
  las 02:00, lee los eventos del día anterior, calcula la ocupación por
  aula, deja la tabla del informe en `serving/` y termina antes de las
  06:00.
- **consumidor_continuo**: no. Hay una sola consulta al día, a las 08:00.
- **conclusion_arquitectura**: batch
- **por_que_no_la_otra**: un Kafka con Spark Structured Streaming 24/7
  tendría máquina, broker y checkpoint encendidos 24 horas para un
  resultado que se mira una vez a las 08:00, así que nadie aprovecha la
  frescura de segundos y solo se paga más coste y más piezas que pueden
  fallar.

**Frases del consumidor**

- **Quién y cuándo:** la persona que reparte las aulas lo abre a las 08:00,
  antes de las primeras clases, para decidir qué aulas asignar ese día.
- **Si llega tarde:** si a las 08:00 el job no ha terminado, decide con el
  informe del día anterior. Se pierde un día de datos, pero no hay riesgo
  para nadie. Además, entre las 06:00 y las 08:00 hay dos horas para
  relanzar el job si ha fallado.
- **Si llega antes:** ninguna acción. Tener el informe a las 03:00 o a las
  06:00 no cambia nada, porque nadie lo mira hasta las 08:00.

## Caso B · Alerta de aforo

- **latencia_util**: menos de 2 minutos desde que entra la persona que
  supera el aforo hasta que salta el aviso.
- **frescura_admitida**: minutos. La cuenta de cada aula tiene que
  reflejar lo que ha pasado en el último minuto o dos.
- **decision**: un query de Structured Streaming como el `temp-stream` de
  la sesión 19: lee los eventos de Kafka, cuenta la ocupación por aula en
  ventanas de 1 minuto y avisa cuando se pasa del aforo. Lleva un trigger
  de pocos segundos y un checkpoint fijo, para que un reinicio no pierda
  la cuenta. Solo está encendido mientras el edificio está abierto: de
  noche se para y, al arrancar, sigue desde el checkpoint, como vimos en
  la prueba de parar y arrancar.
- **consumidor_continuo**: sí. El aviso puede hacer falta en cualquier
  minuto del horario de apertura, y alguien tiene que recibirlo en ese
  momento.
- **conclusion_arquitectura**: streaming
- **por_que_no_la_otra**: un batch nocturno avisaría del exceso de aforo
  cuando el aula ya se ha vaciado. Para bajar de 2 minutos habría que
  lanzarlo cada minuto, y eso es un streaming hecho a mano, sin estado ni
  checkpoint.

**Frases del consumidor**

- **Quién y cuándo:** el conserje o el personal de seguridad del edificio,
  en el momento en que un aula supera el aforo, a cualquier hora en que el
  edificio está abierto.
- **Si llega tarde:** si el aviso llega a los 10 minutos, el aula ha
  estado ese tiempo por encima del aforo sin que nadie actúe. Es un riesgo
  de seguridad, y el aviso ya no sirve para evitarlo.
- **Si llega antes:** ninguna acción nueva. Recibirlo en 10 segundos en
  vez de en 2 minutos no cambia lo que se hace, porque el conserje tarda lo
  mismo en llegar al aula. Por eso no bajaríamos el trigger por debajo de
  unos segundos.

## Cómo encajan las dos

No hay que elegir una sola arquitectura para todo. Los mismos eventos
entran por Kafka: el query de streaming los usa para la alerta durante el
día, y se guardan también en disco para que el job batch de las 02:00
construya el informe. Lo que decide cada caso es la latencia que necesita
su consumidor, no la herramienta que ya está montada.
