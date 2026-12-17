# Quebec Wildfires: Data Quality and Binary Classification

COMP333 — Data Analytics

- **Team members:** Quan; TODO: add the remaining team members.
- **Topic:** Integrate Quebec wildfire and daily weather data, then measure how data preparation and feature engineering affect hotspot and cause classification.
- **LLMs used:** TODO: list the LLMs and model versions used by the team.
- **Final notebook:** [final_project.ipynb](notebooks/final_project.ipynb).
- **Colab link:** TODO: add the final Colab link after converting and verifying the notebook in Colab. The current notebook runs in Databricks.

## Repository

```text
.
├── README.md
├── data/
│   ├── Feux_pt_ori_SHP.zip
│   └── weather_2000_2025.zip
├── prompts/
├── notebooks/
│   └── final_project.ipynb
├── results/
└── .gitignore
```

`prompts/` is reserved for prompts and LLM responses, organized by stage and LLM. `results/` is reserved for the improvement table and comparison results. Both folders currently contain only an empty `.gitkeep` file. Presentation slides will be added later as `slides.pdf`.

## Data

The two original input archives are included in `data/` (about 7.6 MB combined). Use the archives without modifying their contents.

| File | Source | Coverage |
|---|---|---|
| [Feux_pt_ori_SHP.zip](data/Feux_pt_ori_SHP.zip) | SOPFEU / MRNF, [Donnees Quebec](https://www.donneesquebec.ca/), wildfire origin points (CC-BY) | Shapefile; 1972–2024; modeling uses 2000–2024 |
| [weather_2000_2025.zip](data/weather_2000_2025.zip) | Environment and Climate Change Canada, [Historical Climate Data](https://climate.weather.gc.ca/historical_data/search_historic_data_e.html) | Daily CSVs; 30 stations; 2000–2025; 780 files |

To obtain the inputs, download the archives above from this repository. To retrieve weather observations from ECCC directly, replace `<STATION_ID>` and `<YEAR>` in this daily-data URL:

```text
https://climate.weather.gc.ca/climate_data/bulk_data_e.html?format=csv&stationID=<STATION_ID>&Year=<YEAR>&Month=1&Day=1&timeframe=2
```

The archive uses these 30 ECCC Station IDs for each year from 2000 through 2025:

```text
10868, 5642, 5262, 5440, 26892, 5988, 10761, 10872, 5936, 5604,
5203, 5977, 10875, 5701, 26893, 26777, 29714, 5969, 10815, 8539,
5599, 5398, 27194, 5619, 10849, 5606, 5564, 6005, 5966, 10898
```

Stations were screened for April–October temperature and precipitation completeness, then selected to improve spatial coverage of historical fires. The model covers the Intensive protection zone; Nordic-zone fires remain in the cleaned historical data.

## Run the notebook

1. Import `notebooks/final_project.ipynb` into Databricks with Unity Catalog and serverless notebook compute.
2. Run the first setup cell to create the `wildfire_project` catalog, schemas and `bronze.raw_files` volume. The workspace must allow those operations.
3. Upload both ZIPs from `data/` to `/Volumes/wildfire_project/bronze/raw_files/`, keeping their filenames unchanged.
4. Continue through the remaining cells in order. The notebook installs its dependencies and restarts Python before ingestion and modeling.

The notebook contains the recorded execution outputs. It uses Spark, Delta tables, Unity Catalog, the Databricks SDK and MLflow. A Colab runtime conversion is still required to meet the final Colab submission requirement.

## Method

The workflow runs Bronze ingestion, a raw-data baseline, Silver cleaning, Gold integration and feature engineering, then model comparisons. Section 7 tunes the hotspot model; Section 8 reviews reporting-time availability and compares feature groups with fixed model settings.

- **Hotspot classification:** predict whether a grid cell-week contains at least one fire.
- **Cause classification:** classify observed fires as lightning or human-caused; lightning is the positive class.
- **Evaluation:** binary F1, with precision, recall and confusion counts.
- **Time split:** train 2000–2018, validation 2019–2021, test 2022–2024.

Original data-preparation comparisons keep held-out keys, labels, model settings and thresholds fixed. Model and feature selection use validation F1; repeated test comparisons are descriptive. Section 8 uses report-based history to address reporting delays and forecast-time availability. The selected models are available through `review_winners` with their saved thresholds.
