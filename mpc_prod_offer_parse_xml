import math
import os, fnmatch
import io, subprocess
from datetime import datetime
import xml.etree.ElementTree as ET
from opsconfig import Controller, MetaConfig
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DateType
from pyspark.sql import SparkSession

schema = StructType([
  StructField("Published_Product_Offer_Number", StringType(), True),
  StructField("Grandparent_Product_Offer_Number", StringType(), True),
  StructField("Parent_Product_Offer_Number", StringType(), True),
  StructField("Product_Offer_Number", StringType(), True),
  StructField("Constraint_Type", StringType(), True),
  StructField("Minimum_Quantity", IntegerType(), True),
  StructField("Maximum_Quantity", IntegerType(), True),
  StructField("Default_Quantity", IntegerType(), True),
  StructField("Validity_Start_Timestamp", TimestampType(), True),
  StructField("Validity_End_Timestamp", TimestampType(), True),
  StructField("Reference_Type", StringType(), True),
  StructField("Constraint_Depth", IntegerType(), True),
  StructField("Published_Date", DateType(), True),
  StructField("Job_Execution_ID", StringType(), True)
])

format = "%Y-%m-%dT%H:%M:%S"

def level(node):
  return level(parent_map[node])+1 if node in parent_map else 0

def level_bpo(node):
  return level_bpo(parent_map_bpo[node])+1 if node in parent_map_bpo else 0

def exec_main(spark, batch_id, meta_config: 'MetaConfig'):
  business_date = meta_config.job_parameters.run_parameters['business_date']
  hdfs_path = meta_config.job_parameters.tbl_meta_info['directory']
  created_by_jobex_id = meta_config.execution_id
  pattern = str(business_date)[0:8]
  data = []
  spark = SparkSession.builder.appName("XML Parser").getOrCreate()
  
  args = "hdfs dfs -ls /"+hdfs_path+" | awk '{print $8}' | grep '"+pattern+"'"
  proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
  std_out, std_err = proc.communicate() #NOSONAR
  list_of_file_names_with_full_address = filter(None,std_out.decode().splitlines())
  
  for file in list_of_file_names_with_full_address:
    file_rdd = spark.read.text(file, wholetext=True).rdd
    xmlstring = file_rdd.collect()[0][0]
    f = io.StringIO(xmlstring)
    tree = ET.parse(f)
    root = tree.getroot()
    
    for elem in root.iter():
      elem.tag = elem.tag[elem.tag.index('}')+1:]
    rpo = root.find("./commercialStructure/regularProductOfferReference")
    bpo = root.find("./commercialStructure/bundledProductOfferReference")

    try:
      pub = rpo.findtext("./identifier/id")
      prod_type = "rpo"
    except AttributeError:
      prod_type = ""

    try:
      pub = bpo.findtext("./identifier/id")
      prod_type = "bpo"
    except AttributeError:
      if prod_type != "rpo":
        prod_type = ""
    
    if prod_type == "rpo":
      
      global parent_map
      parent_map = dict((c, p) for p in rpo.iter() for c in p)

      constraint_type = ""
      reference_type = ""
      
      temp_tag = ""
      grand_tag = ""
      
      grand = ""
      parent = ""
      
      for elem in rpo.iter():
   
        if "constraint" in elem.tag.lower():
      
          constraint_type = elem.tag
          parent_tag = parent_map[elem]
          parent = parent_tag.findtext("./identifier/id")
        
          minimum_quantity = elem.findtext("./minimumQuantity")
          maximum_quantity = elem.findtext("./maximumQuantity")
          default_quantity = elem.findtext("./defaultQuantity")
          validity_start_timestamp = elem.findtext("./validityPeriod/startTimeStamp")
          validity_end_timestamp = elem.findtext("./validityPeriod/endTimeStamp")
      
          if validity_start_timestamp is not None:
            validity_start_timestamp = datetime.strptime(validity_start_timestamp,format)
      
          if validity_end_timestamp is not None:
            validity_end_timestamp = datetime.strptime(validity_end_timestamp,format)
      
          try:
            temp_tag = parent_map[parent_tag]
          except KeyError:
            grand = pub
           
          try:
            grand_tag = parent_map[temp_tag]
          except KeyError:
            grand = pub
           
          if grand == "":
            grand = grand_tag.findtext("./identifier/id")

          if pub == grand and grand == parent:
            depth = 1
          elif pub == grand:
            depth = 2
          else:
            depth = math.ceil(level(elem)/2)
      
        if "reference" in elem.tag.lower() and "constraint" not in elem.tag.lower():
          reference_type = elem.tag
          
          if elem.findtext("./identifier/id") is not None and constraint_type != "":

            child = elem.findtext("./identifier/id")
            data.append([pub, grand, parent, child, constraint_type, int(minimum_quantity), int(maximum_quantity), int(default_quantity), validity_start_timestamp, validity_end_timestamp, reference_type, depth, datetime.strptime(pattern,'%Y%m%d'), str(created_by_jobex_id)])
            constraint_type = ""
            grand = ""
            parent = ""
            
    if prod_type == "bpo":
      
      global parent_map_bpo
      parent_map_bpo = dict((c, p) for p in bpo.iter() for c in p)

      constraint_type = ""
      reference_type = ""
      
      temp_tag = ""
      grand_tag = ""
      
      grand = ""
      parent = ""
      
      for elem in bpo.iter():
      
        if "constraint" in elem.tag.lower():
      
          constraint_type = elem.tag
          parent_tag = parent_map_bpo[elem]
          parent = parent_tag.findtext("./identifier/id")
        
          minimum_quantity = elem.findtext("./minimumQuantity")
          maximum_quantity = elem.findtext("./maximumQuantity")
          default_quantity = elem.findtext("./defaultQuantity")
          validity_start_timestamp = elem.findtext("./validityPeriod/startTimeStamp")
          validity_end_timestamp = elem.findtext("./validityPeriod/endTimeStamp")
      
          if validity_start_timestamp is not None:
            validity_start_timestamp = datetime.strptime(validity_start_timestamp,format)
      
          if validity_end_timestamp is not None:
            validity_end_timestamp = datetime.strptime(validity_end_timestamp,format)
      
          try:
            temp_tag = parent_map_bpo[parent_tag]
          except KeyError:
            grand = pub
           
          try:
            grand_tag = parent_map_bpo[temp_tag]
          except KeyError:
            grand = pub
           
          if grand == "":
            grand = grand_tag.findtext("./identifier/id")

          if pub == grand and grand == parent:
            depth = 1
          elif pub == grand:
            depth = 2
          else:
            depth = math.ceil(level_bpo(elem)/2)
      
        if "reference" in elem.tag.lower() and "constraint" not in elem.tag.lower():
          reference_type = elem.tag
          
          if elem.findtext("./identifier/id") is not None and constraint_type != "":

            child = elem.findtext("./identifier/id")
            data.append([pub, grand, parent, child, constraint_type, int(minimum_quantity), int(maximum_quantity), int(default_quantity), validity_start_timestamp, validity_end_timestamp, reference_type, depth, datetime.strptime(pattern,'%Y%m%d'), str(created_by_jobex_id)])
            constraint_type = ""
            grand = ""
            parent = ""
    
  df = spark.createDataFrame(data,schema)
  return df.dropDuplicates()
