# Uso de inteligencia artificial

Declaración de cómo se ha usado la IA en este proyecto (Fase 1 · Caché de borde y CDN sobre Ray). Esta página dice para qué se usó, qué decidí yo y cómo comprobé lo que la IA produjo.

```yaml
ai_use:
  used: true
  tools:
    - Claude (Anthropic)
  activities:
    - implementación del código del prototipo
    - generación de pruebas
    - redacción de la documentación y del informe
    - apoyo para explicar y revisar el código
  verification:
    - suite de pruebas automáticas (35 pruebas, algunas contra actores reales de Ray)
    - experimentos E1 a E6 con sus datos en bruto en experiments/results/
    - revisión manual del código y de los documentos generados
    - contraste de lo que se afirma de Ray con los experimentos y la documentación oficial
```

## Qué hizo la IA

La IA me ayudó en estas partes del proyecto:

- **Código:** el origen con versionado y ETag, el borde con caché, TTL, revalidación y single-flight, el router con rendezvous hashing y failover, el cliente `CdnClient` y el generador de carga.
- **Pruebas:** las pruebas unitarias y las pruebas con actores reales de Ray.
- **Experimentos:** los scripts de `experiments/run_phase1.py` y del generador de carga de E6.
- **Documentación:** el informe, el contrato de la API, el mapa de dependencias del middleware, la puerta de salida y el README.

## Qué decidí yo

Las decisiones de implementación las tomé yo como estudiante de Sistemas Distribuidos, y yo las expliqué. La IA propuso variantes y yo elegí. Las principales son:

- Usar actores de Ray y no tasks, porque cada nodo tiene estado.
- La regla de las dos redes: el router no conoce el origen, así que todo el contenido pasa por un borde.
- Rendezvous hashing en lugar de round-robin, para que cada clave tenga «su» borde.
- El modelo de frescura con TTL, `max_stale` y revalidación con ETag, que prioriza la disponibilidad sobre la frescura estricta.
- Single-flight en el borde para proteger al origen.
- Failover con cooldown en el router.
- Un cliente que no expone Ray en su contrato.
- SQLite con log de cambios transaccional en el origen.
- La partición simulada a nivel de aplicación, porque Ray no permite particionar la red.
- El diseño de los experimentos: qué fallo provocar y qué medir en cada uno.

## Cómo comprobé lo que produjo la IA

- **Pruebas automáticas:** 35 pruebas. Algunas se ejecutan contra actores reales de Ray y no solo contra simulaciones.
- **Experimentos:** E1 a E6 provocan fallos reales (muerte de un borde, partición, borde lento, reinicio de un actor) y una carga con distribución Zipf. Los datos crudos están en `experiments/results/`.
- **Lectura y revisión:** leí el código y los documentos generados antes de darlos por buenos.
- **Lo que se afirma de Ray:** el mapa de dependencias cita, fila por fila, el experimento que respalda cada afirmación sobre el comportamiento de Ray.
