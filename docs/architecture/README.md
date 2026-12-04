# Editing the architecture diagrams

| Diagram | Source | Image |
| --- | --- | --- |
| Architecture overview | [overview.drawio](overview.drawio) | [overview.png](overview.png) |
| Component diagram | [components.drawio](components.drawio) | [components.png](components.png) |
| Data model | [class.puml](class.puml) | [class.svg](class.svg) |
| Deployment | [deployment.puml](deployment.puml) | [deployment.svg](deployment.svg) |
| Earthquake detection | [seq-detect.puml](seq-detect.puml) | [seq-detect.svg](seq-detect.svg) |
| Profile switching | [seq-mode-switch.puml](seq-mode-switch.puml) | [seq-mode-switch.svg](seq-mode-switch.svg) |
| Backfill | [seq-backfill.puml](seq-backfill.puml) | [seq-backfill.svg](seq-backfill.svg) |
| Picker restart and redelivery | [seq-redelivery.puml](seq-redelivery.puml) | [seq-redelivery.svg](seq-redelivery.svg) |
| Use cases | [use-cases.drawio](use-cases.drawio) | [use-cases.png](use-cases.png) |

## Draw.io

Open the `.drawio` files in the editor. After editing, export as PNG at 200% to update the images in this folder. [Draw.io editor](https://app.diagrams.net/)

## PlantUML

After editing a `.puml` file, export it again from this folder with the [PlantUML jar](https://plantuml.com/download) and Java.

```powershell
java -jar C:\path\to\plantuml.jar -charset UTF-8 -tsvg *.puml
```

In VS Code, press `Alt+D` to preview a diagram with the PlantUML extension. [VS Code PlantUML extension](https://github.com/qjebbs/vscode-plantuml)

## Technical references

- [GEOFON SeedLink service](https://geofon.gfz.de/waveform/seedlink.php)
- [SeisBench waveform models](https://seisbench.readthedocs.io/en/latest/pages/documentation/models/waveform_models.html)
- [ObsPy STA/LTA trigger tutorial](https://docs.obspy.org/tutorial/code_snippets/trigger_tutorial.html)
- [EMSC](https://www.emsc-csem.org/)
- [Kafka documentation](https://kafka.apache.org/documentation/)
- [Kubernetes Deployments](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)
- [Prometheus overview](https://prometheus.io/docs/introduction/overview/)
- [CodeCarbon methodology](https://docs.codecarbon.io/3.3/explanation/methodology/)
