import os
import logging
import warnings
import sys
# 将项目根目录添加到Python路径
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import pandas as pd
from sklearn.preprocessing import StandardScaler

# 设置pandas显示选项，确保完整显示数据
pd.set_option('display.max_columns', None)
pd.set_option('display.max_rows', None)
pd.set_option('display.width', None)
pd.set_option('display.max_colwidth', None)

# 导入项目内部模块
from utils.database import db_manager

warnings.filterwarnings('ignore')
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def get_data() -> pd.DataFrame:
    """
    从数据库获取客户的月交易笔数、存款余额和渠道活跃度数据
    
    Returns:
        pd.DataFrame: 包含客户特征数据的数据框
    """
    sql_query = """
    SELECT 
        ccp.CUST_NO AS customer_id,
        ccp.CHANNEL_ACTIVE_SCORE AS monthly_transactions,
        (db.FIX_BAL + db.CUR_BAL) AS balance,
        ccp.MB_TRANS_RATE,
        ccp.COUNTER_TRANS_RATE
    FROM 
        customer_channel_preference ccp
    LEFT JOIN 
        deposit_business db ON ccp.CUST_NO = db.CUST_NO
    GROUP BY 
        ccp.CUST_NO, ccp.CHANNEL_ACTIVE_SCORE, db.FIX_BAL, db.CUR_BAL, ccp.MB_TRANS_RATE, ccp.COUNTER_TRANS_RATE
    """
    
    try:
        logging.info("使用项目内置的数据库管理器执行查询...")
        result = db_manager.execute_query(sql_query)
        
        df = pd.DataFrame(result)
        logging.info(f"原始数据列名: {df.columns.tolist()}")
        logging.info(f"原始数据预览:\n{df.head()}")
        logging.info(f"交易率数据:\n{df[['MB_TRANS_RATE', 'COUNTER_TRANS_RATE']].head()}")
        
        # 保留需要的列并处理空值
        df = df[['customer_id', 'monthly_transactions', 'balance', 'MB_TRANS_RATE', 'COUNTER_TRANS_RATE']]
        df['balance'] = df['balance'].fillna(0)
        df['monthly_transactions'] = df['monthly_transactions'].fillna(0)
        
        return df
                
    except Exception as e:
        logging.error(f"获取数据时发生错误: {e}")
        raise
            
    




class KMeansClustering:
    """
    K-means聚类算法实现，用于客户细分分析
    
    Attributes:
        n_clusters: 聚类数量
        max_iter: 最大迭代次数
        tol: 收敛阈值
        centroids: 聚类中心
        scaler: 数据标准化器
    """
    
    def __init__(self, n_clusters=2, max_iter=100, tol=1e-4):
        """
        初始化K-means聚类器
        
        Args:
            n_clusters: 聚类数量，默认为2
            max_iter: 最大迭代次数，默认为100
            tol: 收敛阈值，默认为1e-4
        """
        self.n_clusters = n_clusters
        self.max_iter = max_iter
        self.tol = tol
        self.centroids = None
        self.scaler = StandardScaler()
        
    def fit(self, X):
        """
        拟合K-means模型
        
        Args:
            X: 输入数据，形状为(n_samples, n_features)
            
        Returns:
            self: 拟合后的模型
        """
        X_scaled = self.scaler.fit_transform(X)
        
        # 初始化聚类中心
        np.random.seed(42)
        self.centroids = X_scaled[np.random.choice(X_scaled.shape[0], self.n_clusters, replace=False)]
        
        for _ in range(self.max_iter):
            labels = self._assign_clusters(X_scaled)
            new_centroids = np.array([X_scaled[labels == j].mean(axis=0) for j in range(self.n_clusters)])
            
            # 检查收敛
            if np.linalg.norm(new_centroids - self.centroids) < self.tol:
                break
            
            self.centroids = new_centroids
        
        return self
    
    def _assign_clusters(self, X):
        """
        为每个样本分配最近的聚类中心
        
        Args:
            X: 输入数据
            
        Returns:
            labels: 每个样本的聚类标签
        """
        distances = np.array([np.linalg.norm(X - centroid, axis=1) for centroid in self.centroids]).T
        return np.argmin(distances, axis=1)
    
    def predict(self, X):
        """
        预测新样本的聚类标签
        
        Args:
            X: 输入数据
            
        Returns:
            labels: 预测的聚类标签
        """
        X_scaled = self.scaler.transform(X)
        return self._assign_clusters(X_scaled)
    
    def fit_predict(self, X):
        """
        拟合模型并预测聚类标签
        
        Args:
            X: 输入数据
            
        Returns:
            labels: 预测的聚类标签
        """
        self.fit(X)
        return self.predict(X)
    
    def analyze_customer_segments(self, data, feature_columns=['monthly_transactions', 'balance']):
        """
        分析客户聚类结果并命名
        
        Args:
            data: 包含特征的数据框
            feature_columns: 特征列名列表
            
        Returns:
            result: 包含聚类标签和客户类型的数据框
            cluster_names: 聚类名称字典
        """
        X = data[feature_columns].values
        labels = self.fit_predict(X)
        
        result = data.copy()
        result['cluster'] = labels
        
        # 计算每个聚类的统计特征
        cluster_stats = result.groupby('cluster')[feature_columns].mean()
        
        # 命名聚类
        cluster_names = {}
        for cluster_idx in range(self.n_clusters):
            stats = cluster_stats.loc[cluster_idx]
            trans_freq = "高频交易" if stats['monthly_transactions'] > cluster_stats['monthly_transactions'].mean() else "低频交易"
            balance_level = "高余额" if stats['balance'] > cluster_stats['balance'].mean() else "低余额"
            cluster_names[cluster_idx] = f"{trans_freq}-{balance_level}"
        
        result['base_type'] = result['cluster'].map(cluster_names)
        
        # 确定渠道依赖型
        result['channel_dependency'] = np.where(
            result['MB_TRANS_RATE'] > result['COUNTER_TRANS_RATE'],
            "手机银行依赖型",
            "柜面依赖型"
        )
        
        # 组合成完整的客户类型
        result['customer_type'] = result['base_type'] + "-" + result['channel_dependency']
        
        return result, cluster_names

def perform_customer_clustering(data, n_clusters=4, feature_columns=['monthly_transactions', 'balance']):
    """
    执行客户聚类的便捷函数
    
    Args:
        data: 包含客户数据的数据框
        n_clusters: 聚类数量
        feature_columns: 特征列名
        
    Returns:
        clustered_data: 包含聚类结果的数据框
        cluster_names: 聚类名称字典
    """
    kmeans = KMeansClustering(n_clusters=n_clusters)
    return kmeans.analyze_customer_segments(data, feature_columns)

def ensure_table_exists():
    """
    创建customer_k_means表用于存储聚类结果
    """
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS customer_k_means (
        cust_no VARCHAR(20) PRIMARY KEY COMMENT '客户ID',
        customer_type VARCHAR(100) COMMENT '完整客户类型'
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='客户K-Means聚类结果表';
    """
    
    try:
        db_manager.execute_update(create_table_sql)
        logging.info("成功创建表customer_k_means")
    except Exception as e:
        logging.error(f"创建表customer_k_means失败: {e}")
        raise

def insert_clustering_results(clustered_data):
    """
    将聚类结果插入数据库表customer_k_means
    
    Args:
        clustered_data: 包含聚类结果的数据框
    """
    # 准备插入数据 - 只包含cust_no和customer_type字段，并去重
    insert_data = []
    seen_cust_ids = set()
    
    for _, row in clustered_data.iterrows():
        cust_id = row['customer_id']
        if cust_id not in seen_cust_ids:
            seen_cust_ids.add(cust_id)
            insert_data.append((cust_id, row['customer_type']))
    
    # 记录准备插入的数据量
    logging.info(f"准备插入 {len(insert_data)} 条唯一客户记录到customer_k_means表")
    
    # 执行批量插入
    insert_sql = """
    INSERT INTO customer_k_means (cust_no, customer_type)
    VALUES (%s, %s)
    ON DUPLICATE KEY UPDATE customer_type = VALUES(customer_type)
    """
    
    try:
        if not insert_data:
            logging.info("没有数据需要插入")
            return 0
            
        affected_rows = db_manager.execute_update(insert_sql, insert_data)
        
        # 根据影响行数提供更准确的日志信息
        if affected_rows == 0:
            if len(insert_data) > 0:
                logging.info(f"所有 {len(insert_data)} 条记录已存在于customer_k_means表中且数据相同，无需更新")
            else:
                logging.info("没有数据需要插入/更新到customer_k_means表")
        else:
            logging.info(f"成功插入/更新 {affected_rows} 条记录到customer_k_means表")
        
        return affected_rows
    except Exception as e:
        logging.error(f"插入数据失败: {e}")
        raise

def main():
    """
    主函数 - 执行客户聚类分析并将结果插入数据库
    """
    # 获取数据
    try:
        data = get_data()
        logging.info(f"成功获取数据：\n{data.head()}")
        logging.info(f"数据总量：{len(data)} 条")
    except Exception as e:
        logging.error(f"获取数据失败: {e}")
        return 1
    
    # 验证数据完整性
    required_columns = ['monthly_transactions', 'balance', 'MB_TRANS_RATE', 'COUNTER_TRANS_RATE']
    for col in required_columns:
        if col not in data.columns:
            logging.error(f"数据缺少必要的列: '{col}'")
            return 1
    
    # 执行聚类
    clustered_data, cluster_names = perform_customer_clustering(data, n_clusters=4)
    
    # 输出聚类结果
    logging.info("\n=== 聚类结果 ===")
    result_columns = ['customer_id', 'monthly_transactions', 'balance', 'MB_TRANS_RATE', 'COUNTER_TRANS_RATE', 'customer_type']
    logging.info(clustered_data[result_columns])
    
    logging.info(f"\n=== 基础聚类类型 ===")
    logging.info(cluster_names)
    
    logging.info("\n=== 每个基础聚类的统计信息 ===")
    cluster_stats = clustered_data.groupby('cluster')[['monthly_transactions', 'balance']].mean()
    logging.info(cluster_stats)
    
    logging.info("\n=== 8种客户类型的分布 ===")
    type_distribution = clustered_data['customer_type'].value_counts()
    logging.info(type_distribution)
    
    # 确保表存在
    ensure_table_exists()
    
    # 获取用户确认
    while True:
        user_input = input("是否将聚类结果插入数据库表customer_k_means？(y/n): ").strip().lower()
        if user_input in ['y', 'n']:
            break
        print("请输入y或n")
    
    if user_input == 'y':
        try:
            insert_clustering_results(clustered_data)
            logging.info("聚类结果已成功插入数据库")
        except Exception as e:
            logging.error(f"插入数据失败: {e}")
            return 1
    else:
        logging.info("已取消插入操作")
        print("聚类结果未插入数据库")
    
    return 0

if __name__ == "__main__":
    import numpy as np
    import sys
    sys.exit(main())
