<a className="gh-badge" href="https://datahub.io/core/london-median-housing-affordability"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

In 2025 a typical London home cost 11 times a typical Londoner's yearly full-time earnings, down from almost 14 in 2021 but up from 7 in 2002. The ratio of median house price to median earnings for every London borough, London and the English regions each year since 2002, from the ONS via the London Datastore.

The data is updated annually (the job checks monthly; the latest release, in March 2026, added 2025, and the next is due March 2027) by a scheduled GitHub Actions job.

## Data

Source: [London Datastore, ratio of house prices to residence-based earnings](https://data.london.gov.uk/download/ratio-house-prices-earnings-borough/122ea18a-cb44-466e-a314-e0c62a32529e/ratio-house-price-earnings-residence-based.xls) (Excel file, sheet of median ratios), which takes its figures from the [Office for National Statistics](https://www.ons.gov.uk/peoplepopulationandcommunity/housing/datasets/ratioofhousepricetoresidencebasedearningslowerquartileandmedian).

- Each ratio is the median house price in an area divided by the median yearly earnings of full-time workers who live there.
- **Prices from 2013 on come from a different ONS source than earlier ones**, so be careful with changes across 2012 and 2013.
- **England in 2025 is corrected here to 7.64, the ONS figure.** The London Datastore file gives 8.31, which is the ONS's five-year average.
- The ONS has since revised some earlier figures, mostly for 2024, that the London Datastore has not updated. For London as a whole the change is small (11.8 instead of 11.7 in 2024); for a few boroughs it is larger, such as Islington (14.5 instead of 13.2).
- The City of London has too few sales or workers in most years; those cells are blank.

## Preparation

Process is recorded and automated in python script:

```
python -m venv .venv
source .venv/bin/activate
pip install -r scripts/requirements.txt
python scripts/home_affordability.py
```

## Automation

Up-to-date (auto-updates every month) london median housing affordability dataset could be found on the datahub.io:
https://datahub.io/core/london-median-housing-affordability

## License

The figures are Crown copyright, published by the Office for National Statistics under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/). Reuse them freely with credit to the ONS.
