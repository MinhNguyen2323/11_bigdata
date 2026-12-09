"""Huấn luyện V2: local scikit-learn; HDFS là nguồn tùy chọn."""
import argparse, json, platform
from pathlib import Path
import joblib, numpy as np, pandas as pd, sklearn
from threadpoolctl import threadpool_limits
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import RandomForestClassifier, HistGradientBoostingClassifier
from sklearn.metrics import (average_precision_score, roc_auc_score, precision_recall_curve,
                             precision_score, recall_score, fbeta_score, confusion_matrix)
from sklearn.utils.class_weight import compute_sample_weight
from fraud_features import make_features, RAW_FIELDS, CAT, NUM, TARGET, DATE

def read_data(path):
    if str(path).startswith("hdfs://"):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("FraudV2Batch").getOrCreate()
        try:
            return (spark.read.option("header", True).option("multiLine", True)
                    .option("escape", '"').csv(str(path)).toPandas())
        finally:
            spark.stop()
    return pd.read_csv(path)

def scores(y, prob, t):
    pred = prob >= t
    tn, fp, fn, tp = confusion_matrix(y,pred,labels=[0,1]).ravel()
    return dict(AP=float(average_precision_score(y,prob)), ROC_AUC=float(roc_auc_score(y,prob)),
                F2=float(fbeta_score(y,pred,beta=2,zero_division=0)),
                precision=float(precision_score(y,pred,zero_division=0)),
                recall=float(recall_score(y,pred,zero_division=0)),
                threshold=float(t), TN=int(tn),FP=int(fp),FN=int(fn),TP=int(tp))

def threshold_from_validation(y,p):
    precision, recall, thresholds = precision_recall_curve(y,p)
    f2 = 5*precision[:-1]*recall[:-1]/np.maximum(4*precision[:-1]+recall[:-1],1e-15)
    return float(thresholds[np.argmax(f2)])

def run(path, root):
    root=Path(root)
    for name in ["results","models","assets"]: (root/name).mkdir(parents=True,exist_ok=True)
    df=read_data(path)
    df[TARGET]=pd.to_numeric(df[TARGET],errors="raise")
    if not df[TARGET].isin([0,1]).all(): raise ValueError("Nhãn không hợp lệ")
    df[DATE]=pd.to_datetime(df[DATE],format="mixed",errors="raise")
    if df["Transaction ID"].duplicated().any(): raise ValueError("Trùng Transaction ID; cần kiểm tra trước")
    df=df.sort_values(DATE,kind="stable").reset_index(drop=True)
    q=df[DATE].quantile([.7,.85])
    masks=[df[DATE]<q.iloc[0],(df[DATE]>=q.iloc[0])&(df[DATE]<q.iloc[1]),df[DATE]>=q.iloc[1]]
    parts=[df.loc[m].copy() for m in masks]
    assert sum(map(len,parts))==len(df)
    assert parts[0][DATE].max()<parts[1][DATE].min() and parts[1][DATE].max()<parts[2][DATE].min()
    X=[make_features(p) for p in parts]; y=[p[TARGET].astype(int).to_numpy() for p in parts]
    assert all(len(np.unique(v))==2 for v in y)
    split=pd.DataFrame([dict(split=n,rows=len(p),fraud=int(p[TARGET].sum()),fraud_rate=float(p[TARGET].mean()),
                             start=str(p[DATE].min()),end=str(p[DATE].max())) for n,p in zip(["train","validation","test"],parts)])
    split.to_csv(root/"results/splits.csv",index=False)
    print(split.to_string(index=False),flush=True)
    def prep():
        return ColumnTransformer([("num",Pipeline([("impute",SimpleImputer(strategy="median")),("scale",StandardScaler())]),NUM),
                                  ("cat",OneHotEncoder(handle_unknown="ignore",sparse_output=False),CAT)])
    models={"Logistic Regression":LogisticRegression(max_iter=300,random_state=42),
            "Random Forest":RandomForestClassifier(n_estimators=60,max_depth=10,min_samples_leaf=15,n_jobs=2,random_state=42),
            "Histogram Gradient Boosting":HistGradientBoostingClassifier(max_iter=100,max_leaf_nodes=15,min_samples_leaf=30,
                                                                          learning_rate=.1,random_state=42,early_stopping=False)}
    weights=compute_sample_weight("balanced",y[0])
    fitted={}; rows=[]; val_probs={}
    with threadpool_limits(limits=2):
        for name,model in models.items():
            pipe=Pipeline([("preprocess",prep()),("model",model)])
            pipe.fit(X[0],y[0],model__sample_weight=weights)
            pv=pipe.predict_proba(X[1])[:,1]
            t=threshold_from_validation(y[1],pv)
            rows.append(dict(model=name,**scores(y[1],pv,t)))
            fitted[name]=pipe; val_probs[name]=pv
            print(name,rows[-1],flush=True)
        comparison=pd.DataFrame(rows).sort_values("AP",ascending=False)
        comparison.to_csv(root/"results/validation_metrics.csv",index=False)
        # Chốt mô hình theo AP validation, ngưỡng F2 validation; test chỉ cho mô hình đã chọn.
        winner=comparison.iloc[0]; name=winner["model"]; t=float(winner["threshold"])
        pipe=fitted[name]; ptest=pipe.predict_proba(X[2])[:,1]
        final=dict(model=name,**scores(y[2],ptest,t),random_AP=float(y[2].mean()),
                   validation_AP=float(winner["AP"]),sklearn_version=sklearn.__version__,
                   python_version=platform.python_version())
        # Artifact chỉ gồm pipeline, không có dữ liệu khách hàng.
        joblib.dump(pipe,root/"models/fraud_pipeline.joblib",compress=3)
        config=dict(model=name,threshold=t,features=RAW_FIELDS,sklearn_version=sklearn.__version__,
                    score_semantics="class-weighted score; not calibrated probability")
        (root/"models/config.json").write_text(json.dumps(config,indent=2),encoding="utf-8")
        (root/"results/test_metrics.json").write_text(json.dumps(final,indent=2),encoding="utf-8")
        # Demo replay 30 dòng test liên tiếp, bỏ nhãn và thông tin không cần thiết.
        sample=parts[2].head(30)[RAW_FIELDS].copy()
        # Địa chỉ gốc không được đưa vào artifact public; tạo cặp chuỗi giả giữ đúng trạng thái khớp.
        match=(sample["Shipping Address"].astype(str).str.strip().str.lower()==sample["Billing Address"].astype(str).str.strip().str.lower())
        sample["Shipping Address"]="demo_address_A"
        sample["Billing Address"]=np.where(match,"demo_address_A","demo_address_B")
        sample["Transaction ID"]=[f"demo-{i:03}" for i in range(1,len(sample)+1)]
        sample.to_csv(root/"results/stream_sample_30.csv",index=False)
        replay_scores=pipe.predict_proba(make_features(sample))[:,1]
        assert np.allclose(replay_scores,ptest[:30])
        pd.DataFrame({"transaction_id":sample["Transaction ID"],"fraud_score":replay_scores,
                      "predicted_fraud":(replay_scores>=t).astype(int)}).to_csv(root/"results/offline_replay.csv",index=False)
        print("FINAL",final,flush=True)
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    pr, rec, _=precision_recall_curve(y[2],ptest)
    fig,ax=plt.subplots(figsize=(6.5,4))
    ax.plot(rec,pr,label=f"{name} (AP={final['AP']:.4f})")
    ax.axhline(final["random_AP"],ls="--",label="Random ranking baseline")
    ax.scatter([final["recall"]],[final["precision"]],label="Locked validation threshold")
    ax.set(xlabel="Recall",ylabel="Precision",xlim=(0,1),ylim=(0,1),title="Held-out temporal test")
    ax.legend(fontsize=8); fig.tight_layout(); fig.savefig(root/"assets/test_pr_curve.png",dpi=150); plt.close(fig)
    fig,ax=plt.subplots(figsize=(6.5,3.8))
    ax.bar(comparison["model"],comparison["AP"]); ax.set(ylabel="Average Precision",title="Model selection: validation only")
    ax.tick_params(axis="x",labelrotation=12); fig.tight_layout(); fig.savefig(root/"assets/validation_ap.png",dpi=150); plt.close(fig)
    return final

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--data",required=True)
    parser.add_argument("--root",default=str(Path(__file__).resolve().parents[1]))
    args=parser.parse_args()
    run(args.data,args.root)
