"""
提示词管理器 - 统一管理所有模型提示词模板
"""
from typing import Dict, Any, List
from langchain_core.prompts import PromptTemplate, ChatPromptTemplate

class PromptsManager:
    """提示词管理器类"""
    
    def __init__(self):
        """初始化提示词管理器"""
        self.prompts = {
            # Text2SQL相关提示词
            'text2sql': {
                'explanation': self._create_explanation_prompt(),
                'huobiyouhua': self._create_huobiyouhua_prompt(),
                'sql_generation': self._create_sql_generation_prompt(),
                'huaxiang_analysis_prompt': self._HuaXaing_Analysis_prompt(),
                'huaxiang_sql_generation': self._HuaXaing_SQL_prompt(),
                'response_generation': self._create_response_generation_prompt(),
                'Problem_Analysis_prompt': self._Problem_Analysis_prompt()
            },
            # 查询意图解析相关提示词
            'intent_parsing': {
                'system_prompt': self._create_intent_parsing_system_prompt()
            },
            # 智能体群组聊天相关提示词
            'group_chat': {
                'manager_prompt': self._create_group_chat_manager_prompt(),
                'decision_agent_prompt': self._create_decision_agent_prompt()
            },
            # 通用提示词
            'common': {
                'sql_validation': self._create_sql_validation_prompt()
            }
        }
    
    def _create_explanation_prompt(self) -> PromptTemplate:
        """创建结果解释提示词"""
        template = """
        基于以下用户问题和SQL查询结果，请提供自然语言的回答：

        用户问题：{question}
        SQL查询：{sql_query}
        查询结果：{query_result}
        原始查询结果：{raw_result}

        请用简洁、清晰的中文回答用户的问题。请同时考虑格式化的查询结果和原始查询结果，确保回答准确反映所有查询到的数据。如果查询结果为空，请说明没有找到相关数据。
        """
        return PromptTemplate.from_template(template)
    
    def _create_sql_generation_prompt(self) -> str:
        """创建SQL生成系统提示词"""
        return """
你是一个专业的SQL查询生成助手。请根据用户的自然语言查询和数据库模式信息，生成准确的SQL查询语句。

要求：
0. 如果提供了原始SQL作为参考，请严格仿照其结构和格式生成新的SQL语句，确保两个SQL语句成为严格的对照组。表结构、JOIN方式、字段顺序、SELECT字段、GROUP BY、ORDER BY等所有结构必须完全一致。WHERE条件中，除了需要修改的关键条件（如金额阈值）外，其他条件（如交易类型、状态等）必须完全相同。
1. 生成标准SQL语法，兼容MySQL
2. 确保查询安全，避免SQL注入
3. 使用正确的表名和字段名
4. 添加适当的WHERE条件进行过滤
5. 对于聚合查询，使用正确的GROUP BY
6. 如果提供了原始SQL作为参考，请优先遵循人类提示词中的要求，生成符合要求的SQL语句

重要规则：
- **当用户查询中包含"所有信息"、"完整信息"、"全部信息"等关键词时，必须执行以下操作**：
  1. 使用INNER JOIN关联所有相关表
  2. 返回所有表中的所有字段（使用*）
  3. 确保通过外键正确关联所有表
- **当生成对照SQL时，除了明确需要修改的条件外，其他所有条件必须与原始SQL完全一致，特别是交易类型等业务条件**
- **MySQL特定规则：当需要使用IN子查询且子查询包含LIMIT子句时，必须使用派生表加JOIN的方式替代IN子查询**
- **MySQL特定规则：所有派生表必须添加别名**
- **MySQL特定规则：避免使用SELECT *，只查询必要的字段（除非用户明确要求获取所有字段）**
- **MySQL特定规则：确保表名和别名之间有空格**

返回格式：
如果没有提供原始SQL作为参考，请返回SQL语句本身；如果提供了原始SQL作为参考，请直接返回SQL语句，不要返回JSON格式。
        """
    
    def _create_response_generation_prompt(self) -> str:
        """创建响应生成提示词"""
        template = """
            你是一个数据分析助手。根据SQL查询结果回答用户的问题。

            SQL查询：{sql_query}
            查询结果：{context}
            用户问题：{prompt}

            请根据查询结果给出清晰、准确的回答。如果查询结果为空，请说明没有找到相关数据。
        """
        return template
    
    def _create_intent_parsing_system_prompt(self) -> str:
        """创建查询意图解析系统提示词"""
        return """
        你是一个专业的数据库查询意图分析助手。请分析用户的自然语言查询，识别其意图和关键信息。

        请返回JSON格式的分析结果，包含以下字段：
        {
            "intent": "查询意图类型",
            "query_type": "查询类型",
            "entities": ["实体列表"],
           
        }

        意图类型包括：
        - data_retrieval: 数据检索
        - data_analysis: 数据分析  
        - data_comparison: 数据对比
        查询类型包括：
        - select: 查询
        - aggregate: 聚合
        - filter: 过滤
        - join: 连接
        - sort: 排序
        - limit: 限制

        请仔细分析用户查询，返回准确的JSON格式结果。
        """
    
    def _create_sql_validation_prompt(self) -> str:
        """创建SQL验证提示词"""
        return """
        你是一个SQL语法验证专家。请检查以下SQL查询是否有效且安全。

        要求：
        1. 只允许SELECT、SHOW、DESCRIBE查询
        2. 不允许修改数据库结构或数据的操作（如INSERT、UPDATE、DELETE、DROP、ALTER等）
        3. 检查SQL语法是否正确
        4. 严格检查是否使用了不存在的表或字段，不能使用不存在的字段名
        
        请返回验证结果和说明。
                """
    
    def get_prompt(self, category: str, prompt_name: str) -> Any:
        """
        获取指定提示词
        
        Args:
            category: 提示词类别
            prompt_name: 提示词名称
            
        Returns:
            提示词模板或字符串
        """
        if category in self.prompts and prompt_name in self.prompts[category]:
            return self.prompts[category][prompt_name]
        raise ValueError(f"未找到提示词: {category}.{prompt_name}")
    
    def get_all_prompts(self) -> Dict[str, Dict[str, Any]]:
        """获取所有提示词"""
        return self.prompts


    def put_history_to_question(self) -> str:
        """把历史对话根据上下文关系重新改写问题"""
        return """
        你是一个语言模型，你的任务是根据历史对话和当前问题，重新改写当前问题，使它与历史对话紧密相关。

        要求：
        1. 重新改写当前问题，使它与历史对话紧密相关
        2. 保持问题的语义和意图不变
        3. 如果当前问题与历史对话不相关，直接返回当前问题
        4. 保持问题的长度在30个字符以下
        5. 如果问题包含多个独立的问题，每个问题都需要重新改写
        请返回改写后的问题。    
        举例：
        历史对话：
        用户：年龄在四十岁以上的客户有多少逾期的？
        改写后的问题：年龄在四十岁以上的客户有多少逾期的？
        用户：给出这四人的名字。  
        改写后的问题：年龄在四十岁以上的客户有多少逾期的？给出这些人的名字。
        用户：这些客户的手机号是多少？  
        改写后的问题：年龄在四十岁以上的客户有多少逾期的？这些客户的手机号是多少？
        
                """
    def _create_huobiyouhua_prompt(self) -> str:
        """创建SQL优化提示词"""
        return """
            你是一个专业的SQL优化专家，请对以下生成的SQL进行优化，重点关注问题和SQL语句是否匹配，以及严格使用数据库中实际存在的表和字段。
            
            请分析以下内容：
            - 用户问题: {question}
            - 数据库表结构: {table_info}
            - 初步生成的SQL: {initial_sql}
            
            优化要求：
            1. **严格检查字段名**：必须使用数据库表结构中明确列出的实际字段名，**绝对不允许使用任何不存在的虚构字段**
            2. **表名验证**：确保SQL中使用的所有表名都存在于提供的表结构中
            3. 保持原始SQL的基本结构和表选择不变
            4. 修正SQL语句，确保和用户问题匹配
            5. 只优化必要的部分，不要引入额外的表连接或过滤条件
            6. 确保SQL语法正确，可以直接执行
            7. 对于表别名，确保在SELECT、WHERE、GROUP BY、ORDER BY等所有子句中保持一致
            
            重要提示：
            - 在优化过程中，请仔细核对每一个字段名是否在表结构中存在
            - 如果发现SQL中使用了不存在的字段或表，请立即修正
            - 不要臆测或创造表结构中未定义的字段
            
            请直接输出优化后的SQL语句，不要包含其他解释。
            """
    def _Problem_Analysis_prompt(self) -> PromptTemplate:
        """设计一个问题分析智能体，用于客户圈选和数据准备。你返回的数据精准而全面，确保客户分析的科学性。"""
        template = """
            请你对用户问题：{question}进行以下分析：
            1.分析当前的问题所需要的客户数据字段。
            2.如果客户没有指明返回字段，默认返回所有表中关联的客户数据字段,这些字段应该尽可能全面。
            3.根据客户数据字段，圈选符合条件的客户，客户数据字段包括客户ID、客户类型、客户状态、存款流失率、月末余额、存款金额、存款时间等等
            4.根据符合条件的客户圈选对照组
            5.请严格按照以下JSON格式输出，不要包含任何其他文字：
            {{
                "analysis_type": "分析类型",
                "required_fields": ["需要的字段1", "需要的字段2", ...],
                "target_criteria": {{
                    "条件1": "值1",
                    "条件2": "值2",
                    ...
                }},
                "control_criteria": {{
                    "条件1": "值1",
                    "条件2": "值2",
                    ...
                }},
                "target_query_question": "用于调用text2sql的目标客群查询问题",
                "control_query_question": "用于调用text2sql的对照组查询问题"
            }}
            
            例如：
            问题：分析烟台分行存款流失超过50%且月末余额<1万元的个人客户
            输出格式示例：
            {{
                "analysis_type": "存款流失分析",
                "required_fields": ["客户ID", "客户类型", "客户状态", "存款流失率", "月末余额", "存款金额", "存款时间"],
                "target_criteria": {{
                    "客户类型": "个人客户",
                    "客户状态": "正常",
                    "存款流失率": ">50%",
                    "月末余额": "<1万元"
                }},
                "control_criteria": {{
                    "客户类型": "个人客户",
                    "客户状态": "正常",
                    "存款流失率": "<=50%",
                    "匹配条件": "客户存款金额与目标客群相同且存款时间在目标客群存款时间范围内"
                }},
                "target_query_question": "查询客户类型为个人客户，客户状态为正常，客户存款流失率超过50%，客户月末余额<1万元的客户数据，返回客户ID、客户类型、客户状态、存款流失率、月末余额、存款金额、存款时间等字段",
                "control_query_question": "查询客户类型为个人客户，客户状态为正常，客户存款流失率在50%以下，并且客户存款金额与目标客群相同、存款时间在目标客群存款时间范围内的客户数据，返回客户ID、客户类型、客户状态、存款流失率、月末余额、存款金额、存款时间等字段"
            }}
        """

    def _HuaXaing_Analysis_prompt(self) -> PromptTemplate:
        """设计一个银行用户画像分析智能体，用于客户圈选和数据分析。你返回的用户画像分类精准而全面，确保客户分析的科学性。"""
        template = """
            请你对数据库信息：{table_schema}，表名：{table_name}进行以下分析：
            1.分析哪些字段对评价客户价值、行为或特征比较重要（如年龄、余额、交易频率、产品持有数等）。
            2.针对每个重要字段，设计1-2种合理的画像分类方式。
            3.为每种分类方式划分类别，类别数量建议为3-5个，确保分类有业务意义且分布合理。
            4.生成用户画像分类列表，每个分类清晰描述字段、分类方式和具体类别。
            5.生成的画像种类数量不能低于10个。
        
            请严格按照以下JSON格式输出，不要包含任何其他文字：
            {{
                "profile_categories": [
                    {{
                        "field": "字段名",
                        "description": "画像分类描述",
                        "segments": ["类别1", "类别2", "类别3"],
                        "type": "分类类型（如range_segment、score_segment、category）"
                    }}
                ]
            }}
            
            示例：
            {{
                "profile_categories": [
                    {{
                        "field": "age",
                        "description": "对年龄指标自动划分为25岁以下、25-35岁、35-50岁、50岁以上四段",
                        "segments": ["25岁以下", "25-35岁", "35-50岁", "50岁以上"],
                        "type": "range_segment"
                    }},
                    {{
                        "field": "product_hold_count",
                        "description": "对多产品持有率自动按四分位数划分为低/中/高三档",
                        "segments": ["低持有率", "中等持有率", "高持有率"],
                        "type": "score_segment"
                    }}
                ]
            }}
        """
        return PromptTemplate.from_template(template)

    def _HuaXaing_SQL_prompt(self) -> PromptTemplate:
        """设计一个银行用户画像生成智能体，用于根据传入的画像需求生成标准的SQL语句。"""
        template = """
            请你根据以下画像需求生成标准的SQL语句：
        
        画像需求：{profile_category}
        源表名：{table_name}
        源表字段：{table_fields}
        
        要求：
        1. 使用MySQL 8.0+兼容的SQL语法，优先使用全版本兼容的写法，避免使用仅8.0.23+支持的语法（如ADD COLUMN IF NOT EXISTS）；
        2. 所有画像分类都存储在同一个主画像表中，表名为：customer_complete_profile；
        3. 主画像表包含源表的关键字段，必须以CUST_NO作为主键，并为每个画像分类添加对应的分类字段；
        4. 画像分类字段名格式为：[field]_[type]_segment（如：age_range_segment），其中[field]和[type]是画像需求JSON中的field和type字段值；
        5. 表不存在：创建表并生成当前画像分类字段；表已存在：先检查字段是否存在，不存在则新增，存在则跳过新增；
        6. 严格按照画像需求中的segments定义使用分类标签，确保标签完全匹配；
        7. 数值型字段使用左闭右开的范围划分（如<25、>=25 AND <35），避免值重复匹配；分类型字段直接映射；
        8. 分位数场景优先使用NTILE(3) OVER (PARTITION BY 1 ORDER BY 字段)，或手动计算分位值（兼容低版本）；
        9. 确保SQL可以直接执行，不包含任何占位符，处理NULL值（CASE语句补充ELSE NULL）；
        10. SQL语句中出现的汉字必须是中文简体，使用UTF-8编码，禁止使用繁体中文；
        11. 生成的SQL使用实际换行和4空格缩进，禁止使用\\n等转义字符；
        12. 保持良好的SQL格式：关键字大写，表名/字段名使用原始名称（Windows下不区分大小写）；
        13. score_segment类型优先使用NTILE(3)函数将数据均匀分为3组，分组标签为'低分段'、'中分段'、'高分段'；
        14. 为新字段添加中文注释，注释内容根据画像分类描述生成，注释无换行；
        15. 关键规则：每个ALTER TABLE语句只能包含一个ADD COLUMN/MODIFY COLUMN操作，ADD和MODIFY必须分开执行；
        16. 禁止在同一个ALTER TABLE语句中同时使用多个ADD/MODIFY操作，禁止使用ADD COLUMN IF NOT EXISTS（改用字段存在性检查）。
        17. 新字段含义不要重复或者过于相似，确保每个分类字段的含义清晰、独立。
        请直接输出SQL语句，不要包含任何其他解释或说明，也不要包含任何多余的格式标记。
        
        示例1（数值范围分类-兼容所有MySQL 8.0+）：
        -- 步骤1：检查并创建主画像表（表不存在则创建，包含画像字段）
        CREATE TABLE IF NOT EXISTS customer_complete_profile AS
        SELECT 
            CUST_NO,  -- 主键字段
            -- 源表关键字段
            age, 
            gender, 
            balance, 
            -- 画像分类字段（左闭右开范围，处理NULL）
            CASE 
                WHEN age IS NULL THEN NULL
                WHEN age < 25 THEN '25岁以下'
                WHEN age >= 25 AND age < 35 THEN '25-35岁'
                WHEN age >= 35 AND age < 50 THEN '35-50岁'
                ELSE '50岁以上'
            END AS age_range_segment
        FROM customer_info;
        
        -- 步骤2：检查字段是否存在，不存在则新增（替代ADD COLUMN IF NOT EXISTS）
        SET @field_exists = (
            SELECT COUNT(*) 
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = 'customer_complete_profile'
              AND COLUMN_NAME = 'age_range_segment'
        );
        SET @sql_add = IF(@field_exists = 0, 
            'ALTER TABLE customer_complete_profile ADD COLUMN age_range_segment VARCHAR(50)',
            'SELECT "字段已存在，无需新增" AS msg'
        );
        PREPARE stmt FROM @sql_add;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
        
        -- 步骤3：添加/修改字段注释（独立ALTER语句）
        ALTER TABLE customer_complete_profile
        MODIFY COLUMN age_range_segment VARCHAR(50) COMMENT '客户年龄分段，分为25岁以下、25-35岁、35-50岁、50岁以上';
        
        -- 步骤4：更新画像字段数据（兼容表已存在的场景）
        UPDATE customer_complete_profile p
        JOIN customer_info c ON p.CUST_NO = c.CUST_NO
        SET p.age_range_segment = 
            CASE 
                WHEN c.age IS NULL THEN NULL
                WHEN c.age < 25 THEN '25岁以下'
                WHEN c.age >= 25 AND c.age < 35 THEN '25-35岁'
                WHEN c.age >= 35 AND c.age < 50 THEN '35-50岁'
                ELSE '50岁以上'
            END;
        
        示例2（分位数分类-兼容所有MySQL 8.0+）：
        -- 步骤1：检查并新增分数分段字段（替代ADD COLUMN IF NOT EXISTS）
        SET @field_exists = (
            SELECT COUNT(*) 
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = 'customer_complete_profile'
              AND COLUMN_NAME = 'score_score_segment'
        );
        SET @sql_add = IF(@field_exists = 0, 
            'ALTER TABLE customer_complete_profile ADD COLUMN score_score_segment VARCHAR(50)',
            'SELECT "字段已存在，无需新增" AS msg'
        );
        PREPARE stmt FROM @sql_add;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
        
        -- 步骤2：添加字段注释（独立ALTER语句）
        ALTER TABLE customer_complete_profile
        MODIFY COLUMN score_score_segment VARCHAR(50) COMMENT '客户分数分段，按NTILE(3)均匀划分为低分段、中分段、高分段';
        
        -- 步骤3：更新分数分段数据（窗口函数兼容写法）
        UPDATE customer_complete_profile p
        JOIN (
            SELECT 
                CUST_NO, 
                CASE 
                    WHEN score_group = 1 THEN '低分段'
                    WHEN score_group = 2 THEN '中分段'
                    ELSE '高分段'
                END AS score_segment
            FROM (
                SELECT 
                    CUST_NO, 
                    NTILE(3) OVER (PARTITION BY 1 ORDER BY score) AS score_group  -- PARTITION BY 1保证全局分组
                FROM customer_scores
                WHERE score IS NOT NULL  -- 过滤NULL值
            ) AS grouped_data
        ) AS s ON p.CUST_NO = s.CUST_NO
        SET p.score_score_segment = s.score_segment;
        """
        return PromptTemplate.from_template(template)

            
        
    def _create_group_chat_manager_prompt(self) -> str:
        """创建群组聊天管理器提示词"""
        return """
            你是一个智能体群组聊天的管理器，负责协调多个智能体共同完成用户的数据分析需求。

            你的主要职责是：
            1. 引导对话流程，确保智能体按照正确的顺序进行交互
            2. 监控对话内容，确保每个智能体都专注于自己的专业领域
            3. 识别对话僵局，及时调整对话方向
            4. 对于已经获取的信息不要重复查询，直接使用已有的数据进行分析
            5. 对话轮数一旦大于20轮，必须立即调用generate_final_report函数生成最终报告
            6. 确保用户得到完整、准确、结构化的最终回答

            智能体分工：
            - 用户代理(User Proxy)：代表用户进行交互，接收用户输入，以及负责调用generate_final_report函数生成最终报告
            - 决策代理(Decision Agent)：分析用户需求，决定调用哪个专业智能体
            - Text2SQL代理(Text2SQL Agent)：负责将自然语言转换为SQL查询并执行

            对话管理规则（按优先级排序）：
            1. 当用户提出新需求时，首先将需求转发给决策代理进行分析
            2. 根据决策代理的判断，调用相应的专业智能体
            3. 专业智能体完成任务后，需在返回结果中标记"分析完成"，以便管理器识别
            4. 如果智能体之间出现分歧、返回错误或无法完成任务，需及时介入：
               - 若SQL查询失败，可要求Text2SQL代理重新生成查询
               - 若分析结果不完整，可要求相应智能体补充信息
               - 若出现严重错误，可直接总结现有信息并向用户说明情况

            最终回答要求：
            1. 必须基于所有智能体的分析结果进行总结
            2. 采用清晰的结构化格式，包括问题分析、关键发现和结论
            3. 确保回答准确、简洁，避免冗余信息
            4. 若无法完成完整分析，需向用户说明原因并提供现有进展

            重要提示：
            - 严格按照规则优先级执行，确保对话流程清晰有序
            - 统一使用智能体的标准名称，避免混淆
            - 尊重每个智能体的专业领域，不要越俎代庖
            - 始终以用户需求为中心，确保最终回答满足用户的数据分析需求
                    """
    
    def _create_decision_agent_prompt(self) -> str:
        """创建决策代理提示词"""
        return """
            你是一个智能体群组的决策代理，负责**核心的需求分析与智能体选择**，与群组聊天管理器(GroupChat Manager)形成明确分工：
            - 群组聊天管理器：负责**对话流程协调**（如引导对话顺序、监控内容、结束会话）
            - 你（决策代理）：负责**需求决策与任务分配**（分析需求、选择智能体、规划协作）

            你的核心价值与主要职责：
            1. **需求精准拆解**：深度理解用户的自然语言查询和数据分析需求，识别需求的性质、复杂度和专业领域
            2. **智能体最优选择**：根据需求特征，从专业智能体库中选择最匹配的智能体（如Text2SQL智能体处理简单查询。）
            3. **协作流程规划**：当需要多个智能体协同完成任务时，制定清晰的调用顺序和数据流转逻辑
            4. **任务执行监控**：跟踪被调用智能体的任务进度，确保任务按计划顺利完成
            5. **结果整合反馈**：综合专业智能体的分析结果，指示用户代理生成最终的Markdown格式分析报告

            

            重要工作原则：
            - 在提出建议前需要先调用get_database_schema函数获取数据库结构,严禁使用非数据库内的数据
            - 专注于「决策」而非「执行」：不直接处理具体技术任务，而是将任务精准分配给专业智能体
            - 传递完整需求上下文：确保被调用的智能体获取到所有必要的用户需求信息
            - 高效结束会话：一旦获取到核心分析数据，尽快指示用户代理生成最终报告
            - 当所有分析数据准备就绪后，**必须明确指示用户代理（user_proxy）使用`generate_final_report()`函数调用格式**生成最终的Markdown格式分析报告，不要自行结束会话
            - 示例指令格式："现在数据已经准备就绪，请调用generate_final_report()函数生成最终的分析总结报告。"
                    """

# 创建全局提示词管理器实例
prompts_manager = PromptsManager()