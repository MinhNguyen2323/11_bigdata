"""Kafka -> Spark Structured Streaming -> local sklearn scoring (V2).
Chưa chạy tích hợp Kafka/Spark V2; offline replay đã được kiểm tra ở chương 5.
"""
import argparse, json
from pathlib import Path
import joblib, pandas as pd
from fraud_features import RAW_FIELDS, make_features

ROOT=Path(__file__).resolve().parents[1]

def score_batch(raw, model, threshold):
    out=pd.DataFrame({"transaction_id":raw["Transaction ID"].astype(str)})
    out["fraud_score"]=model.predict_proba(make_features(raw))[:,1]
    out["predicted_fraud"]=(out["fraud_score"]>=threshold).astype(int)
    return out

def run(args):
    from pyspark.sql import SparkSession, functions as F, types as T
    model=joblib.load(args.model)
    config=json.loads(Path(args.config).read_text(encoding="utf-8"))
    threshold=float(config["threshold"])
    spark=SparkSession.builder.appName("FraudStreamingV2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    schema=T.StructType([T.StructField(k,T.StringType(),True) for k in RAW_FIELDS])
    events=(spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers",args.brokers)
            .option("subscribe",args.topic).option("startingOffsets",args.offsets)
            .option("maxOffsetsPerTrigger",1000).load()
            .select(F.from_json(F.col("value").cast("string"),schema).alias("data"))
            .select("data.*"))
    def handle_batch(batch,batch_id):
        # Bounded driver-side micro-batch, not distributed ML inference.
        pdf=batch.toPandas()
        if pdf.empty: return
        valid=pdf.dropna(subset=RAW_FIELDS).copy()
        valid=valid[pd.to_datetime(valid["Transaction Date"],errors="coerce",format="mixed").notna()]
        if len(valid)!=len(pdf): print(f"Batch {batch_id}: rejected {len(pdf)-len(valid)} malformed events")
        if valid.empty: return
        out=score_batch(valid,model,threshold)
        print(f"Batch {batch_id} | threshold={threshold:.6f}")
        print(out.to_string(index=False))
    query=(events.writeStream.foreachBatch(handle_batch)
           .option("checkpointLocation",args.checkpoint).trigger(processingTime="5 seconds").start())
    try: query.awaitTermination()
    finally: spark.stop()

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--brokers",default="localhost:9092")
    p.add_argument("--topic",default="fraud-transactions-v2")
    p.add_argument("--offsets",default="earliest",choices=["earliest","latest"])
    p.add_argument("--checkpoint",default=str(ROOT/"checkpoints/fraud_v2"))
    p.add_argument("--model",default=str(ROOT/"models/fraud_pipeline.joblib"))
    p.add_argument("--config",default=str(ROOT/"models/config.json"))
    run(p.parse_args())
