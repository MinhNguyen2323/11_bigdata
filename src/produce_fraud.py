"""Replay CSV giao dịch không có nhãn vào Kafka."""
import argparse, json, time
from pathlib import Path
import pandas as pd
from fraud_features import RAW_FIELDS
def main():
    from kafka import KafkaProducer
    p=argparse.ArgumentParser()
    p.add_argument("--data",default=str(Path(__file__).resolve().parents[1]/"results/stream_sample_30.csv"))
    p.add_argument("--brokers",default="localhost:9092")
    p.add_argument("--topic",default="fraud-transactions-v2")
    p.add_argument("--sleep",type=float,default=.5)
    a=p.parse_args()
    producer=KafkaProducer(bootstrap_servers=a.brokers,value_serializer=lambda x:json.dumps(x).encode("utf-8"))
    try:
        for row in pd.read_csv(a.data,dtype=str,keep_default_na=False)[RAW_FIELDS].to_dict("records"):
            producer.send(a.topic,value=row).get(timeout=10)
            print("Sent",row["Transaction ID"])
            time.sleep(a.sleep)
        producer.flush()
    finally: producer.close()
if __name__=="__main__": main()
