import pandas as pd

# Load the CSV files
employees = pd.read_csv('data/raw/employees.csv')
departments = pd.read_csv('data/raw/department.csv')

# Merge the dataframes on department_id
merged_df = pd.merge(employees, departments, on='department_id', how='left')

# Combine first_name and last_name into a single column
merged_df['emp_name'] = merged_df['first_name'] + ' ' + merged_df['last_name']

# Select only the required columns
result = merged_df[['emp_name', 'department_name']]

# Print the result as a table
print(result.to_string(index=False))
