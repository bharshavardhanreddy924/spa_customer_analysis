"""
Pre-flight Validation Script
Checks if all requirements are met before running the main application
"""

import sys
import os
from pathlib import Path

def check_python_version():
    """Check Python version"""
    print("✓ Checking Python version...")
    version = sys.version_info
    if version.major >= 3 and version.minor >= 8:
        print(f"  ✅ Python {version.major}.{version.minor}.{version.micro} - OK")
        return True
    else:
        print(f"  ❌ Python {version.major}.{version.minor} - Need 3.8+")
        return False

def check_dependencies():
    """Check required packages"""
    print("\n✓ Checking dependencies...")
    required = ['pandas', 'flask', 'flask_cors']
    missing = []
    
    for package in required:
        try:
            __import__(package)
            print(f"  ✅ {package} - Installed")
        except ImportError:
            print(f"  ❌ {package} - Missing")
            missing.append(package)
    
    if missing:
        print(f"\n  Install missing packages:")
        print(f"  python -m pip install {' '.join(missing)}")
        return False
    return True

def check_files():
    """Check required files"""
    print("\n✓ Checking required files...")
    files = {
        'app.py': 'Main application',
        'shopping_trends.csv': 'Dataset',
        'requirements.txt': 'Dependencies list',
        'README.md': 'Documentation'
    }
    
    all_present = True
    for filename, description in files.items():
        if Path(filename).exists():
            size = Path(filename).stat().st_size
            print(f"  ✅ {filename} ({description}) - {size:,} bytes")
        else:
            print(f"  ❌ {filename} ({description}) - Missing")
            all_present = False
    
    return all_present

def check_csv_data():
    """Validate CSV file"""
    print("\n✓ Checking CSV data...")
    try:
        import pandas as pd
        df = pd.read_csv('shopping_trends.csv')
        print(f"  ✅ Dataset loaded - {len(df)} records")
        print(f"  ✅ Columns: {len(df.columns)}")
        
        required_columns = [
            'Customer ID', 'Age', 'Gender', 'Item Purchased',
            'Category', 'Purchase Amount (USD)', 'Location',
            'Review Rating', 'Payment Method'
        ]
        
        missing_cols = [col for col in required_columns if col not in df.columns]
        if missing_cols:
            print(f"  ⚠️  Missing columns: {', '.join(missing_cols)}")
            return False
        
        print(f"  ✅ All required columns present")
        return True
    except Exception as e:
        print(f"  ❌ Error reading CSV: {e}")
        return False

def check_port_availability():
    """Check if port 5000 is available"""
    print("\n✓ Checking port availability...")
    import socket
    
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('localhost', 5000))
            print("  ✅ Port 5000 - Available")
            return True
    except OSError:
        print("  ⚠️  Port 5000 - Already in use")
        print("     Either stop the process using it or change Config.PORT in app.py")
        return True  # Non-critical, can change port

def main():
    """Run all checks"""
    print("=" * 60)
    print("🚀 PRE-FLIGHT VALIDATION")
    print("Real-Time Customer Analytics System")
    print("=" * 60)
    
    checks = [
        check_python_version(),
        check_dependencies(),
        check_files(),
        check_csv_data(),
        check_port_availability()
    ]
    
    print("\n" + "=" * 60)
    if all(checks):
        print("✅ ALL CHECKS PASSED!")
        print("\n🎉 System is ready to run!")
        print("\nTo start the application:")
        print("  1. Run: python app.py")
        print("  2. Open browser: http://localhost:5000")
        print("=" * 60)
        return 0
    else:
        print("❌ SOME CHECKS FAILED!")
        print("\nPlease fix the issues above before running the application.")
        print("=" * 60)
        return 1

if __name__ == '__main__':
    exit(main())
