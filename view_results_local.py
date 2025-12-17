"""
View Local Results
Query and analyze data stored in local Parquet files

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import pandas as pd
import os
import glob
from datetime import datetime
import warnings
warnings.filterwarnings('ignore')

def load_data(path="./data/streaming_output"):
    """Load all Parquet files"""
    try:
        # Find all parquet files
        parquet_files = glob.glob(os.path.join(path, "*.parquet"))
        
        if not parquet_files:
            print(f"❌ No data files found in {path}")
            print("💡 Run kafka_producer.py and spark_streaming_local.py first!")
            return None
        
        print(f"📊 Found {len(parquet_files)} data files")
        
        # Read all parquet files
        df = pd.read_parquet(path)
        print(f"✅ Loaded {len(df)} records")
        return df
        
    except Exception as e:
        print(f"❌ Error loading data: {e}")
        return None

def print_header(text):
    """Print formatted header"""
    print("\n" + "=" * 70)
    print(f"📊 {text}")
    print("=" * 70)

def show_summary(df):
    """Show summary statistics"""
    print_header("SUMMARY STATISTICS")
    
    print(f"\n💰 Total Revenue: ${df['purchase_amount'].sum():,.2f}")
    print(f"🛒 Total Transactions: {len(df):,}")
    print(f"📈 Average Sale: ${df['purchase_amount'].mean():.2f}")
    print(f"⭐ Average Rating: {df['review_rating'].mean():.2f}/5.0")
    print(f"🏆 Highest Sale: ${df['purchase_amount'].max():.2f}")
    print(f"📉 Lowest Sale: ${df['purchase_amount'].min():.2f}")

def show_top_categories(df):
    """Show top categories by sales"""
    print_header("TOP CATEGORIES BY REVENUE")
    
    category_sales = df.groupby('category').agg({
        'purchase_amount': ['sum', 'count', 'mean']
    }).round(2)
    
    category_sales.columns = ['Total Sales ($)', 'Transactions', 'Avg Sale ($)']
    category_sales = category_sales.sort_values('Total Sales ($)', ascending=False)
    
    print(category_sales.to_string())

def show_top_products(df):
    """Show top products"""
    print_header("TOP 10 PRODUCTS")
    
    top_products = df.groupby('item_purchased').agg({
        'purchase_amount': ['sum', 'count']
    }).round(2)
    
    top_products.columns = ['Total Sales ($)', 'Count']
    top_products = top_products.sort_values('Total Sales ($)', ascending=False).head(10)
    
    print(top_products.to_string())

def show_location_analysis(df):
    """Show location analysis"""
    print_header("TOP 10 LOCATIONS BY REVENUE")
    
    location_sales = df.groupby('location').agg({
        'purchase_amount': ['sum', 'count']
    }).round(2)
    
    location_sales.columns = ['Total Sales ($)', 'Transactions']
    location_sales = location_sales.sort_values('Total Sales ($)', ascending=False).head(10)
    
    print(location_sales.to_string())

def show_payment_methods(df):
    """Show payment method distribution"""
    print_header("PAYMENT METHOD DISTRIBUTION")
    
    payment_dist = df['payment_method'].value_counts()
    payment_sales = df.groupby('payment_method')['purchase_amount'].sum().round(2)
    
    payment_df = pd.DataFrame({
        'Transactions': payment_dist,
        'Total Sales ($)': payment_sales
    }).sort_values('Total Sales ($)', ascending=False)
    
    print(payment_df.to_string())

def show_demographics(df):
    """Show customer demographics"""
    print_header("CUSTOMER DEMOGRAPHICS")
    
    print("\n👥 Gender Distribution:")
    gender_dist = df['gender'].value_counts()
    for gender, count in gender_dist.items():
        print(f"   {gender}: {count} ({count/len(df)*100:.1f}%)")
    
    print("\n🎂 Age Statistics:")
    print(f"   Average Age: {df['age'].mean():.1f} years")
    print(f"   Age Range: {df['age'].min()} - {df['age'].max()} years")
    
    # Age groups
    df['age_group'] = pd.cut(df['age'], 
                             bins=[0, 25, 35, 45, 55, 65, 100],
                             labels=['18-24', '25-34', '35-44', '45-54', '55-64', '65+'])
    
    age_groups = df['age_group'].value_counts().sort_index()
    print("\n   Age Groups:")
    for group, count in age_groups.items():
        print(f"   {group}: {count} ({count/len(df)*100:.1f}%)")

def show_discount_impact(df):
    """Show discount impact"""
    print_header("DISCOUNT IMPACT ANALYSIS")
    
    discount_analysis = df.groupby('discount_applied').agg({
        'purchase_amount': ['count', 'sum', 'mean']
    }).round(2)
    
    discount_analysis.columns = ['Transactions', 'Total Sales ($)', 'Avg Sale ($)']
    
    print(discount_analysis.to_string())

def show_seasonal_trends(df):
    """Show seasonal trends"""
    print_header("SEASONAL TRENDS")
    
    season_sales = df.groupby('season').agg({
        'purchase_amount': ['sum', 'count', 'mean']
    }).round(2)
    
    season_sales.columns = ['Total Sales ($)', 'Transactions', 'Avg Sale ($)']
    season_sales = season_sales.sort_values('Total Sales ($)', ascending=False)
    
    print(season_sales.to_string())

def show_time_analysis(df):
    """Show time-based analysis"""
    if 'timestamp' not in df.columns:
        return
    
    print_header("TIME-BASED ANALYSIS")
    
    df['hour'] = pd.to_datetime(df['timestamp']).dt.hour
    hourly = df.groupby('hour').agg({
        'purchase_amount': ['sum', 'count']
    }).round(2)
    
    hourly.columns = ['Total Sales ($)', 'Transactions']
    print("\nLast 10 Hours of Activity:")
    print(hourly.tail(10).to_string())

def export_to_csv(df):
    """Export data to CSV"""
    try:
        output_file = f"analytics_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        df.to_csv(output_file, index=False)
        print(f"\n✅ Data exported to: {output_file}")
    except Exception as e:
        print(f"❌ Error exporting data: {e}")

def main():
    """Main function"""
    print("\n" + "=" * 70)
    print("🛍️  REAL-TIME CUSTOMER ANALYTICS - LOCAL RESULTS VIEWER")
    print("=" * 70)
    print("Team: Srivanth Srinivasan, Boru Harshavardhan Reddy,")
    print("      Niranjan Mallikarjun Sindhur")
    print("=" * 70)
    
    # Load data
    df = load_data()
    if df is None:
        return
    
    # Show all analytics
    show_summary(df)
    show_top_categories(df)
    show_top_products(df)
    show_location_analysis(df)
    show_payment_methods(df)
    show_demographics(df)
    show_discount_impact(df)
    show_seasonal_trends(df)
    show_time_analysis(df)
    
    # Export option
    print("\n" + "=" * 70)
    response = input("\n💾 Export data to CSV? (y/n): ")
    if response.lower() == 'y':
        export_to_csv(df)
    
    print("\n✅ Analysis complete!")
    print("\n💡 Tip: Run this script anytime to see updated results!")
    print("=" * 70 + "\n")

if __name__ == "__main__":
    main()
