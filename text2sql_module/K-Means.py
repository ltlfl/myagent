import numpy as np
import pandas as pd
from sklearn.preprocessing import StandardScaler
import warnings
warnings.filterwarnings('ignore')

class KMeansClustering:
    """
    K-means聚类算法实现，用于客户细分分析
    
    功能：
    1. 数据标准化处理
    2. K-means聚类计算
    3. 聚类结果分析与命名
    4. 支持三维度聚类（月交易笔数、存款余额、渠道活跃度）
    """
    
    def __init__(self, n_clusters=2, max_iter=100, tol=1e-4):
        """
        初始化K-means聚类器
        
        参数：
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
        
        参数：
        X: 输入数据，形状为(n_samples, n_features)
        
        返回：
        self: 拟合后的模型
        """
        # 数据标准化
        X_scaled = self.scaler.fit_transform(X)
        
        # 初始化 centroids
        np.random.seed(42)
        self.centroids = X_scaled[np.random.choice(X_scaled.shape[0], self.n_clusters, replace=False)]
        
        for i in range(self.max_iter):
            # 分配聚类
            labels = self._assign_clusters(X_scaled)
            
            # 计算新的 centroids
            new_centroids = np.array([X_scaled[labels == j].mean(axis=0) for j in range(self.n_clusters)])
            
            # 检查收敛
            if np.linalg.norm(new_centroids - self.centroids) < self.tol:
                break
            
            self.centroids = new_centroids
        
        return self
    
    def _assign_clusters(self, X):
        """
        为每个样本分配最近的聚类中心
        
        参数：
        X: 输入数据
        
        返回：
        labels: 每个样本的聚类标签
        """
        distances = np.array([np.linalg.norm(X - centroid, axis=1) for centroid in self.centroids]).T
        return np.argmin(distances, axis=1)
    
    def predict(self, X):
        """
        预测新样本的聚类标签
        
        参数：
        X: 输入数据
        
        返回：
        labels: 预测的聚类标签
        """
        X_scaled = self.scaler.transform(X)
        return self._assign_clusters(X_scaled)
    
    def fit_predict(self, X):
        """
        拟合模型并预测聚类标签
        
        参数：
        X: 输入数据
        
        返回：
        labels: 预测的聚类标签
        """
        self.fit(X)
        return self.predict(X)
    
    def analyze_customer_segments(self, data, feature_columns=['monthly_transactions', 'balance', 'channel_activity']):
        """
        分析客户聚类结果并命名
        
        参数：
        data: 包含特征的数据框
        feature_columns: 特征列名列表
        
        返回：
        result: 包含聚类标签和客户类型的数据框
        cluster_names: 聚类名称字典
        """
        # 提取特征
        X = data[feature_columns].values
        
        # 拟合模型并预测
        labels = self.fit_predict(X)
        
        # 添加聚类标签到数据框
        result = data.copy()
        result['cluster'] = labels
        
        # 计算每个聚类的统计特征
        cluster_stats = result.groupby('cluster')[feature_columns].mean()
        
        # 命名聚类
        cluster_names = {}
        for cluster_idx in range(self.n_clusters):
            stats = cluster_stats.loc[cluster_idx]
            
            # 分析交易频率
            if stats['monthly_transactions'] > cluster_stats['monthly_transactions'].mean():
                trans_freq = "高频交易"
            else:
                trans_freq = "低频交易"
            
            # 分析余额
            if stats['balance'] > cluster_stats['balance'].mean():
                balance_level = "高余额"
            else:
                balance_level = "低余额"
            
            # 分析渠道活跃度
            if stats['channel_activity'] > cluster_stats['channel_activity'].mean():
                channel = "手机银行依赖型"
            else:
                channel = "柜面依赖型"
            
            # 组合成完整名称
            cluster_name = f"{trans_freq}-{balance_level}-{channel}"
            cluster_names[cluster_idx] = cluster_name
        
        # 添加客户类型列
        result['customer_type'] = result['cluster'].map(cluster_names)
        
        return result, cluster_names

def perform_customer_clustering(data, n_clusters=2, feature_columns=['monthly_transactions', 'balance', 'channel_activity']):
    """
    执行客户聚类的便捷函数
    
    参数：
    data: 包含客户数据的数据框
    n_clusters: 聚类数量
    feature_columns: 特征列名
    
    返回：
    clustered_data: 包含聚类结果的数据框
    cluster_names: 聚类名称字典
    """
    # 创建K-means实例
    kmeans = KMeansClustering(n_clusters=n_clusters)
    
    # 执行聚类分析
    clustered_data, cluster_names = kmeans.analyze_customer_segments(data, feature_columns)
    
    return clustered_data, cluster_names

if __name__ == "__main__":
    # 示例用法
    import pandas as pd
    import numpy as np
    
    # 创建示例数据
    np.random.seed(42)
    n_samples = 100
    
    # 高频交易-高余额-手机银行依赖型客户
    cluster1 = pd.DataFrame({
        'monthly_transactions': np.random.normal(30, 5, n_samples),
        'balance': np.random.normal(10000, 2000, n_samples),
        'channel_activity': np.random.normal(80, 10, n_samples)
    })
    
    # 低频交易-低余额-柜面依赖型客户
    cluster2 = pd.DataFrame({
        'monthly_transactions': np.random.normal(5, 2, n_samples),
        'balance': np.random.normal(1000, 300, n_samples),
        'channel_activity': np.random.normal(20, 5, n_samples)
    })
    
    # 合并数据
    data = pd.concat([cluster1, cluster2], ignore_index=True)
    
    # 执行聚类
    clustered_data, cluster_names = perform_customer_clustering(data, n_clusters=2)
    
    # 打印结果
    print("聚类结果：")
    print(clustered_data.head())
    print("\n聚类名称：")
    for cluster_idx, name in cluster_names.items():
        print(f"聚类 {cluster_idx}: {name}")
    
    # 打印每个聚类的统计信息
    print("\n聚类统计信息：")
    print(clustered_data.groupby('customer_type')[['monthly_transactions', 'balance', 'channel_activity']].mean())
