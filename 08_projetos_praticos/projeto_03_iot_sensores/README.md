# Projeto 03 — Sensores IoT em Real-Time

## Visão Geral

Simula uma rede de sensores IoT monitorando condições ambientais em uma instalação industrial.

```
4 Sensores IoT (temperatura + umidade)
       │
       ▼ (leituras a cada 1 segundo)
Topic: iot-sensores
       │
       ▼
consumer_sensores_delta.py
    ├── NORMAL  → acumula no batch
    ├── ALERTA  → exibe warning + acumula
    ├── CRITICO → alerta imediato + acumula
    └── A cada 20 leituras → Delta Lake
```

## Sensores Configurados

| Sensor | Local | Temp Normal | Temp Alerta |
|--------|-------|-------------|-------------|
| SENSOR-A | Sala de Servidores | 18-24°C | 16-28°C |
| SENSOR-B | Linha de Produção | 20-35°C | 18-40°C |
| SENSOR-C | Câmara Frigorífica | -5 a 5°C | -8 a 8°C |
| SENSOR-D | Sala Limpa | 21-23°C | 19-25°C |

## Como Executar

```bash
# Terminal 1
python 08_projetos_praticos/projeto_03_iot_sensores/consumer_sensores_delta.py

# Terminal 2
python 08_projetos_praticos/projeto_03_iot_sensores/producer_sensores.py
```

## Análise Histórica com Delta Lake

```python
from deltalake import DeltaTable
import pandas as pd

dt = DeltaTable("./delta_lake/iot_sensores")
df = dt.to_pandas()

# Temperatura média por sensor
print(df.groupby("sensor_id")["temperatura"].mean())

# Alertas críticos
criticos = df[df["status"] == "CRITICO"]
print(f"Total de eventos críticos: {len(criticos)}")

# Evolução temporal de um sensor
sensor_a = df[df["sensor_id"] == "SENSOR-A"].sort_values("timestamp")
print(sensor_a[["timestamp", "temperatura", "status"]].tail(20))
```
