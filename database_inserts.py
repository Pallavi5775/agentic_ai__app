import json
import requests
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
url = "http://localhost:8181/api/v3/query_sql"
token = "apiv3_LxQpind2YVfjQbaI8TmIso8g0VIZWkg2cxCRXxZUWeI1-QlpqCO81XL0Ula33CMerlVrhUWOmSRig8TCKkFL-g"
db_name = "market_bucket"

# The InfluxQL query you want to run
query = "SELECT * FROM market_prices"

# Send GET request
response = requests.get(
    url,
    auth=("any", token),  # username: any, password: token
    params={
        "db": db_name,
        "q": query
    },
    verify=False           # only if using self-signed certs
)

# Check for errors
if response.status_code != 200:
    print(f"Error: {response.status_code} - {response.text}")
else:
    import pandas as pd
    import matplotlib.pyplot as plt
    import seaborn as sns

    # Example: data from API
    data = response.json()
    df = pd.DataFrame(data)
    df['time'] = pd.to_datetime(df['time'])

    # Compute absolute percent change to measure movement speed
    df['abs_pct_change'] = df['pct_change'].abs()

    # ---- Macro view: average volatility per asset type ----
    asset_speed = df.groupby('asset_type')['abs_pct_change'].mean().sort_values(ascending=False).reset_index()

    # ---- Micro view: top N symbols per asset type ----
    top_n = 3
    symbol_speed = df.groupby(['asset_type', 'symbol'])['abs_pct_change'].mean().reset_index()
    top_symbols = symbol_speed.groupby('asset_type').apply(lambda x: x.nlargest(top_n, 'abs_pct_change')).reset_index(drop=True)

    # ---- Plot combined figure ----
    fig, axes = plt.subplots(1, 2, figsize=(16, 6))

    # Macro bar chart
    sns.barplot(data=asset_speed, x='asset_type', y='abs_pct_change', ax=axes[0], palette='Set2')
    axes[0].set_title('Average Movement Speed per Asset Type', fontsize=14)
    axes[0].set_ylabel('Average Absolute % Change')
    axes[0].set_xlabel('Asset Type')
    axes[0].grid(axis='y', alpha=0.3)

    # Micro bar chart
    sns.barplot(data=top_symbols, x='symbol', y='abs_pct_change', hue='asset_type', ax=axes[1], palette='Set2')
    axes[1].set_title(f'Top {top_n} Fastest Moving Symbols per Asset Type', fontsize=14)
    axes[1].set_ylabel('Average Absolute % Change')
    axes[1].set_xlabel('Symbol')
    axes[1].grid(axis='y', alpha=0.3)
    axes[1].legend(title='Asset Type', fontsize=9)

    plt.tight_layout()
    plt.show()
