# Quebec Wildfires: Data Quality and Binary Classification

COMP333 — Data Analytics

- **Team members:** Quan; Vinh, Clinton, Hui, Maxime, Andrew.
- **Topic:** Join Quebec wildfire records with daily weather data, then measure how each data-preparation step changes two classifiers: where fires will occur (hotspot) and what caused them (cause).
- **LLMs used:** OpenAI Codex (GPT-6.1), which built this notebook, and Claude Opus 5.5 (Anthropic), which built a separate local pipeline for comparison.
- **Final notebook:** [final_project.ipynb](notebooks/final_project.ipynb)
- **Prompt history:** [prompt_history.docx](prompts/prompt_history.docx)

## Repository

```text
.
├── README.md
├── data/
│   ├── Feux_pt_ori_SHP.zip
│   └── weather_2000_2025.zip
├── notebooks/
│   └── final_project.ipynb
├── prompts/
│   └── prompt_history.docx
├── results/
│   ├── CodexPipeline_ImprovementTable.pdf
│   └── COMP333_LLMComparison.pdf
└── .gitignore
```

`prompts/` holds the prompt history for the Codex pipeline, organized by stage. `results/` holds the stage-by-stage improvement table and the comparison of the two LLMs. Presentation slides will be added as `slides.pdf`.

## Data

The two original input archives are in `data/` (about 7.6 MB together). Use them without changing their contents.

| File                                                | Source                                                                                                                                           | Coverage                                                 |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------- |
| [Feux_pt_ori_SHP.zip](data/Feux_pt_ori_SHP.zip)     | SOPFEU / MRNF wildfire origin points, [Données Québec "Feux de forêt"](https://www.donneesquebec.ca/recherche/dataset/feux-de-foret) (CC-BY 4.0) | Shapefile; 44,471 fires, 1972–2024; models use 2000–2024 |
| [weather_2000_2025.zip](data/weather_2000_2025.zip) | Environment and Climate Change Canada, [Historical Climate Data](https://climate.weather.gc.ca/historical_data/search_historic_data_e.html)      | Daily CSVs; 30 stations × 26 years = 780 files           |

To download the weather directly from ECCC, replace `<STATION_ID>` and `<YEAR>` in this URL:

```text
https://climate.weather.gc.ca/climate_data/bulk_data_e.html?format=csv&stationID=<STATION_ID>&Year=<YEAR>&Month=1&Day=1&timeframe=2
```

The archive uses these 30 ECCC Station IDs for every year from 2000 to 2025:

```text
10868, 5642, 5262, 5440, 26892, 5988, 10761, 10872, 5936, 5604,
5203, 5977, 10875, 5701, 26893, 26777, 29714, 5969, 10815, 8539,
5599, 5398, 27194, 5619, 10849, 5606, 5564, 6005, 5966, 10898
```

The stations were picked from ECCC's [Station Inventory](https://collaboration.cmc.ec.gc.ca/cmc/climate/Get_More_Data_Plus_de_donnees/Station%20Inventory%20EN.csv). They were screened for April–October temperature and precipitation completeness, then chosen to put as many historical fires as possible near a station.

The two sources overlap from 2000 to 2024. The models cover the Intensive protection zone only: Nordic-zone fires are a median 399 km from the nearest station, too far for its weather to describe the fire.

## Tasks, metric and split

- **Hotspot:** for each 0.5° grid cell and week (April–October), predict whether at least one fire starts. 235,162 cell-weeks, of which 4.1% have a fire.
- **Cause:** for each fire, predict lightning (positive) or human. 13,476 fires, of which 28% are lightning.
- **Metric:** binary F1, with precision, recall and confusion counts for context. Fires are rare, so accuracy would reward a model that never predicts one.
- **Split by time:** train 2000–2018, validation 2019–2021, test 2022–2024. Every choice is made on validation, and frozen before the test scores are computed.
- **Timing:** every feature describes the time before the Monday of its week, because the model is meant to be run on Monday mornings.

## Pipeline stages

| Stage                         | What happens                                                                                                                                                                                               | Notebook      |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| Data integration              | Each fire goes into a 0.5° grid cell, and each cell is matched to its nearest station within 300 km (spatial join). Each week is matched to that station's weather from before its Monday (temporal join). | Sections 2, 5 |
| Baseline                      | Trained on the joined data with no cleaning: week number, cell location, and the previous day's temperature, precipitation and gust.                                                                       | Sections 2–3  |
| Data discovery                | Codex analysed the integrated data and listed problems, which we checked against the raw files and fixed in cleaning.                                                                                      | Section 4     |
| Cleaning (stages 2–13)        | Duplicate removal, text-to-number conversion, range and consistency checks, rain + snow derivation, past-only gap filling, and a final consistency check.                                                  | Section 4     |
| Transformation (stages 14–15) | Recent weather summaries and fire history.                                                                                                                                                                 | Sections 5–6  |
| Feature selection (stage 16)  | Permutation importance on the training years; keeps 8 features per model.                                                                                                                                  | Section 6     |
| Modeling (stage 17)           | Cutoff tuning, 8 vs 16 features, class weighting, and a 64-setup sweep of tree settings with a rolling check.                                                                                              | Section 7     |
| Timing review                 | Fire history rebuilt from report dates, because 1,027 of 13,665 fires were reported on or after the following Monday. Predictor groups then added in steps: 15, 25, 28 and 32 predictors.                  | Section 8     |
| Testing                       | Final choices frozen on validation, then scored once on 2022–2024.                                                                                                                                         | Sections 7–8  |

## Results

Validation / test F1, with the difference from the baseline in brackets:

| Model                                                               | Hotspot                                 | Cause                                   |
| ------------------------------------------------------------------- | --------------------------------------- | --------------------------------------- |
| Baseline (raw joined data)                                          | 0.1794 / 0.1306                         | 0.5900 / 0.6985                         |
| After cleaning (stage 13)                                           | 0.1841 / 0.1332 (+0.0047 / +0.0026)     | 0.5884 / 0.7017 (−0.0016 / +0.0032)     |
| After feature selection (stage 16)                                  | 0.2069 / 0.1619 (+0.0276 / +0.0313)     | 0.5960 / 0.7030 (+0.0060 / +0.0045)     |
| After hotspot tuning (stage 17)                                     | 0.3239 / 0.2533 (+0.1445 / +0.1227)     | unchanged                               |
| **Final** (report-date history; hotspot 32 predictors, cause raw 6) | **0.3361 / 0.2589** (+0.1567 / +0.1283) | **0.6357 / 0.6950** (+0.0457 / −0.0035) |

- **Hotspot:** test F1 nearly doubles. Most of the gain comes from tuning the alert cutoff (15.7% instead of 50%) and from fire-history features. Cleaning makes the data correct, but moves F1 by less than 0.01.
- **Cause:** extra weather and history features helped on validation but not on test, so the final cause model keeps the 6 baseline predictors.

The F1 for every one of the 17 stages, and for each Section 8 step, is in the notebook and in the [prompt history](prompts/prompt_history.docx).

## Verification

- Row counts are checked against the sources: 44,471 fires, 780 weather files, 9,497 days per station.
- Every joined table is checked for duplicate keys. The cell list, stations and evaluation rows are fixed before any experiment, so every stage is scored on the same rows.
- Every cleaning action is recorded in `silver.cleaning_log`, with the number of rows it affected.
- Choices are made on validation only. Finalists are also checked year by year: train on the earlier years, set the cutoff on 2019 and score 2020, then set it on 2020 and score 2021.
- The final choices (hotspot: 32 predictors; cause: raw 6) are printed before any test score is computed.

## LLM use

- **Prompt history:** [prompts/prompt_history.docx](prompts/prompt_history.docx) records, for each stage, what we asked Codex, what it recommended, how we checked it and what we changed, including where we disagreed with it.
- **Two LLMs:** two team members worked in parallel, one with Codex (this notebook) and one with Claude Opus 5.5 (a local pandas/scikit-learn pipeline with three rolling validation blocks). [COMP333_LLMComparison.pdf](results/COMP333_LLMComparison.pdf) compares their approaches and results. On the same 2022–2024 test years, Codex scored higher on hotspot (0.2589 vs 0.2453) and Claude on cause (0.6968 vs Codex's 32-predictor 0.5784). Using both helped: Codex found the reporting-date leak, and Claude contributed the rolling validation and bootstrap noise check.
- **Direct LLM prediction:** TODO. Give each LLM the data with the target column, ask it to predict the 2022–2024 test rows, and compare its F1 with our models (hotspot 0.2589, cause 0.6950).
- **Dataset awareness:** TODO. Before sharing the files, ask each LLM what it already knows about the SOPFEU fire records and the ECCC station data, and record whether it was right.

## Run the notebook

1. Import `notebooks/final_project.ipynb` into Databricks with Unity Catalog and serverless notebook compute.
2. Run the first setup cell. It creates the `wildfire_project` catalog, the schemas and the `bronze.raw_files` volume, so the workspace must allow those operations.
3. Upload both ZIPs from `data/` to `/Volumes/wildfire_project/bronze/raw_files/`, keeping their filenames.
4. Run the remaining cells in order. The notebook installs its dependencies and restarts Python before ingestion and modeling.

The notebook includes its recorded outputs. It uses Spark, Delta tables, Unity Catalog, the Databricks SDK and MLflow. It still needs converting to run in Colab, as the final submission requires.
