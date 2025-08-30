# ThreadMgrs - 线程池系列实现

ThreadMgrs 包含多个版本的线程池实现（ThreadPoolV1、ThreadPoolV2、ThreadPoolV3），旨在提供高效、灵活的多线程任务管理解决方案。各版本逐步优化线程池的功能和性能，适用于不同场景下的并发任务处理需求。


## 项目结构

```
ThreadMgrs/
├── ThreadPoolV1/       # 线程池第一版实现
├── ThreadPoolV2/       # 线程池第二版实现
├── ThreadPoolV3/       # 线程池第三版实现
└── LICENSE             # Apache License 2.0
```


## 版本说明

### ThreadPoolV1
基础版本线程池，包含核心线程管理和任务提交功能，提供简单的并发任务处理能力。

### ThreadPoolV2
在 V1 基础上优化了任务调度机制，提升了多线程协作效率，适合中等复杂度的并发场景。

### ThreadPoolV3
最新版本，增加了更多灵活的任务处理方式（如带返回值的任务），完善了测试用例，增强了稳定性和易用性。


## 编译与构建

各版本均使用 CMake 构建系统，支持 Unix Makefiles 生成器。

### 编译步骤（以 ThreadPoolV3 为例）：

1. 进入对应版本目录
   ```bash
   cd ThreadPoolV3
   ```

2. 创建并进入 build 目录
   ```bash
   mkdir -p build && cd build
   ```

3. 生成 Makefile
   ```bash
   cmake ..
   ```

4. 编译项目
   ```bash
   make
   ```

5. 运行测试（部分版本支持）
   ```bash
   make test
   ```

## 功能测试

ThreadPoolV3 包含基础功能测试用例，验证线程池的核心能力：
- 默认构造函数生成的线程数量检查
- 自定义线程数的构造函数验证
- 无返回值任务的执行确认
- 带参数和返回值的任务执行结果验证


## 许可证

本项目采用 [Apache License 2.0](LICENSE) 开源许可证，允许自由使用、修改和分发，但需保留原始版权信息并遵守许可证条款。