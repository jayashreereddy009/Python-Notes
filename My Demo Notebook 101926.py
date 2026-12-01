# Databricks notebook source
# this is a commnent
print("welcome to Python")



# COMMAND ----------

# check python version
import sys
print(sys.version)

# COMMAND ----------

# multi line print statement
print("""this is naveen
      I am a data engineer""")
multi_line_variable="""this is naveen
      I am a data engineer"""
print(multi_line_variable)

# COMMAND ----------

# Information about the variable
help(multi_line_variable)
type(multi_line_variable)

# COMMAND ----------

# MAGIC %md
# MAGIC This is a print statement

# COMMAND ----------

print('second line')
print('third line')

# COMMAND ----------

name='Naveen'


# COMMAND ----------

print('my name is',name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select 1 as col_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from samples.accuweather.forecast_daily_calendar_imperial

# COMMAND ----------

