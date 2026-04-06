# CSV Batch

import csv
import json
import os
from collections import defaultdict, Counter

# ==========================================
# SETUP & FILE PATHS
# ==========================================
base_path = '/Users/erlanggaroesdyoko/Documents/JET Prep/'
file_paths = [
    os.path.join(base_path, 'order_history.csv'), 
    os.path.join(base_path, 'clean_customer_info.csv')
]

# ==========================================
# 1. LOAD PHASE (CSV to RAM)
# ==========================================
def load_csv_files(paths):
    all_data = {} 
    for path in paths:
        file_name = os.path.basename(path)
        try:
            # Note: encoding='utf-8-sig' safely strips hidden BOM characters from CSVs
            with open(path, 'r', encoding='utf-8-sig') as file:
                reader = csv.DictReader(file)
                # list() forces all rows into RAM, mimicking exactly how json.load() worked
                all_data[file_name] = list(reader) 
                print(f'Successfully loaded {len(all_data[file_name])} records from {file_name}.')
                
        except FileNotFoundError:
            print(f'WARNING: File {file_name} does not exist.')
            all_data[file_name] = []
            
    return all_data

# ==========================================
# 2. CLEAN & MERGE PHASE (Silver Tier)
# ==========================================
def merged_and_cleaned(orders, customers):
    clean_merged_data = []
    dlq_merge = []

    # O(1) Dictionary Lookup built from the small customer CSV
    profile_map = {str(p.get('customer_id')): p for p in customers if 'customer_id' in p}

    for order in orders:
        try:
            cust_id = str(order.get('Customer ID')).strip()

            if not cust_id or cust_id == 'None':
                raise ValueError ('Customer ID is not found in the order.')
            
            if cust_id not in profile_map:
                raise ValueError (f'Customer ID {cust_id} is not found in the Customer Database.')
            
            merged_data = order.copy()

            # The Trust Boundary (Strings to Floats)
            raw_kpt = merged_data.get('KPT duration (minutes)')
            raw_wait = merged_data.get('Rider wait time (minutes)')
            raw_total = merged_data.get('Total')

            merged_data['KPT duration (minutes)'] = float(raw_kpt) if raw_kpt else 0.0
            merged_data['Rider wait time (minutes)'] = float(raw_wait) if raw_wait else 0.0
            merged_data['Total'] = float(raw_total) if raw_total else 0.0

            # PII Removal
            customer_data = profile_map[cust_id].copy()
            customer_data.pop('phone_number', None)
            customer_data.pop('email', None)
            
            # Merge
            merged_data.update(customer_data)
            merged_data['merge_status'] = 'SUCCESS'
                
            clean_merged_data.append(merged_data)
        
        except Exception as e:
            error_packet = {
                'error_log': str(e),
                'original_record': order,
                'team_action': 'Verify Customer Database.'
            }
            dlq_merge.append(error_packet)
        
    print(f'SUCCESS: {len(clean_merged_data)} | DLQ: {len(dlq_merge)}')
    return clean_merged_data, dlq_merge

# ==========================================
# 3. AGGREGATION PHASE (Gold Tier)
# ==========================================
def aggregate_restaurant(clean_data):
    stats = defaultdict(lambda: {
        'total_sales': 0.0, 
        'num_of_orders': 0,
        'total_items': 0,
        'total_kpt': 0.0,
        'total_wait': 0.0,
        'customer_set': set()
    })

    for record in clean_data:
        res_name = record.get('Restaurant name', 'Unknown')
        res = stats[res_name]

        res['num_of_orders'] += 1
        res['total_sales'] += record.get('Total', 0.0) # Floats guaranteed by Phase 2
        res['customer_set'].add(record.get('Customer ID'))

        # Parsing Items safely
        raw_items = record.get('Items in order', '')
        if raw_items:
            for item_entry in raw_items.split(','):
                try: 
                    quantity = int(item_entry.strip().split(' x ')[0])
                    res['total_items'] += quantity
                except (ValueError, TypeError, IndexError):
                    res['total_items'] += 1
        
        # Time processing
        res['total_kpt'] += record.get('KPT duration (minutes)', 0.0)
        res['total_wait'] += record.get('Rider wait time (minutes)', 0.0)
    
    # Assembly
    final_table = []
    for name, data in stats.items():
        count = data['num_of_orders']
        final_table.append({
            'restaurant_name': name,
            'total_sales': round(data['total_sales'], 2),
            'num_of_orders': count,
            'total_items_sold': data['total_items'],
            'avg_basket_size': round(data['total_items']/count, 2) if count > 0 else 0,
            'avg_kpt': round(data['total_kpt']/count, 2) if count > 0 else 0,
            'avg_time': round(data['total_wait']/count, 2) if count > 0 else 0,
            'unique_customers': len(data['customer_set'])
        })
    
    return sorted(final_table, key=lambda x: x['total_sales'], reverse=True)

# ==========================================
# 4. EXPORT PHASE
# ==========================================
def save_to_csv(data, filename):
    if not data:
        print(f'No data to save for {filename}')
        return
    
    full_path = os.path.join(base_path, filename)
    headings = data[0].keys()
    
    with open(full_path, 'w', newline='', encoding='utf-8-sig') as file:
        writer = csv.DictWriter(file, fieldnames=headings)
        writer.writeheader()   # Headers first
        writer.writerows(data) # Data second

    print(f'Data saved to CSV with total of {len(data)} rows, named as {filename}.')

def save_to_json(data, filename):
    if not data:
        print(f'No data to save for {filename}')
        return
        
    full_path = os.path.join(base_path, filename)
    with open(full_path, 'w', encoding='utf-8') as file:
        json.dump(data, file, indent=4)
        
    print(f'Successfully saved {len(data)} records, named as {filename}.')

# ==========================================
# EXECUTION WORKFLOW
# ==========================================

print("--- Starting Pipeline ---")

# Step 1: Ingest
all_data = load_csv_files(file_paths)
orders = all_data.get('order_history.csv', [])
customers = all_data.get('clean_customer_info.csv', [])

# Step 2: Clean & Mask PII
clean_data, bad_data = merged_and_cleaned(orders, customers)

# Step 3: Extract Business Value
gold_restaurant_metrics = aggregate_restaurant(clean_data)

# Step 4: Distribute Artifacts
save_to_csv(clean_data, 'silver_clean_orders.csv')
save_to_json(bad_data, 'dlq_failed_orders.json')  # Save DLQ as JSON for error readability!
save_to_csv(gold_restaurant_metrics, 'gold_restaurant_metrics.csv')

print("--- Pipeline Complete ---")