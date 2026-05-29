package com.shopee.map.demo;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.shopee.map.schema.HbaseToHiveSchema;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HttpUtils;
import lombok.SneakyThrows;
import org.apache.commons.collections.CollectionUtils;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * @Description Hbase同步到Hive
 * @Author wei.hehw
 * @Date 2022/11/6 16:23
 */
public class HbaseToHiveDemo {
    private static final String PROJECT_CODE = "map_poi";
    private static final String OWNER = "lipeng@shopee.com";
    private static final String URL_REGISTER = "https://datasuite.shopee.io/datahub/api/v1/internal/newTask/hbase/hive?";
    private static final String URL_CHECK = "https://datasuite.shopee.io:443/datahub/api/v1/taskQuery/taskDetail/";
    //private static final String RESOURCE_PATH = "test_resource/hbaseToHiveRegisterArgs.json";
    private static final String RESOURCE_PATH = "pp2reverse_indexids_hbaseToHiveRegisterArgsProdEnv.json";
    private static final String URL_UPDATE = "https://datasuite.shopee.io/datahub/api/v1/internal/newTask/hbase/hive/update?taskId=";

    public static void main(String[] args) {
        // 获取参数
        List<HbaseToHiveSchema.Register> registerParams = getRegisterArgs();
        // 循环调用api
        registerParams.forEach(f -> {
            System.out.println("==============开始处理=================");
            //如果没有taskId， 就去注册；如果有，就去更新
            if (null == f.getTaskId()) {
                register(f);
            } else {
                update(f);
            }
            System.out.println("==============结束处理=================");
        });
    }

    /**
     * 注册hbase to hive任务到datahub
     * @param register register
     * @return void
     * @Author wei.hehw
     * @Description hbase表
     * @Date 2022/11/6 16:19
     **/
    @SneakyThrows
    public static void register(HbaseToHiveSchema.Register register) {

        //1.注册hbase to hive任务到datahub
        String response = HttpUtils.post(URL_REGISTER + "project=" + PROJECT_CODE + "&owner=" + OWNER,
                GsonUtil.BeanToJson(register));
        System.out.println("注册hbase同步hive返回：" + response);
        //注册返回结果转成对象
        HbaseToHiveSchema.RegisterResult registerResult =
                GsonUtil.GsonToBean(response, HbaseToHiveSchema.RegisterResult.class);

        //注册失败，处理流程
        if (null == registerResult || CollectionUtils.isEmpty(registerResult.getNewTasks()) ||  null == registerResult.getNewTasks().get(0).getTaskId()) {
            System.out.println("注册hbase同步hive失败，任务信息：" + GsonUtil.BeanToJson(register) +
                    "失败内容：" + GsonUtil.BeanToJson(registerResult));
            return;
        }
        //注册成功，可以打印ID
        String taskId = registerResult.getNewTasks().get(0).getTaskId();
        System.out.println("请求成功，任务ID：" + taskId);

        /*
        //2.检查Datahub Portal是否注册成功
        String checkResponse = HttpUtils.get(URL_CHECK + taskId);
        System.out.println(checkResponse);
        //检查注册状态返回结果转成对象
        HbaseToHiveSchema.TaskStatus taskStatus =
                GsonUtil.GsonToBean(checkResponse, HbaseToHiveSchema.TaskStatus.class);
        //注册结果失败处理流程
        if ("REGISTERED_FAILED".equals(taskStatus.getTaskStatus())) {
            return;
        }

        System.out.println("请求成功" + taskStatus.getTaskStatus());

        //3.检查Scheduler上同步任务状态
         */
    }

    /**
     * @param  update 更新的参数
     * @Author wei.hehw
     * @Description 更新hbase 同步hive 任务
     * @Date 2022/11/11 19:39
     **/
    public static void update(HbaseToHiveSchema.Register update) {
        String url = URL_UPDATE + update.getTaskId();
        //1.注册hbase to hive任务到datahub
        String response = HttpUtils.post(url, GsonUtil.BeanToJson(update));
        System.out.println("更新注册hbase同步hive返回：" + response);
        //注册返回结果转成对象
        HbaseToHiveSchema.RegisterResult registerResult =
                GsonUtil.GsonToBean(response, HbaseToHiveSchema.RegisterResult.class);

        //注册失败，处理流程
        if (null == registerResult || CollectionUtils.isEmpty(registerResult.getNewTasks()) || null == registerResult.getNewTasks().get(0).getTaskId()) {
            System.out.println("更新注册hbase同步hive失败，任务信息：" +
                    GsonUtil.BeanToJson(update) + "失败内容：" + GsonUtil.BeanToJson(registerResult));
        }
    }

    /**
     * 根据配置文件，获取请求参数
     * @param
     * @return List<Register>
     * @Author wei.hehw
     * @Description
     * @Date 2022/11/11 19:41
     **/
    private static List<HbaseToHiveSchema.Register> getRegisterArgs() {
        try (InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream(RESOURCE_PATH);
             BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));) {
            //json转化为对象
            Type type = new TypeToken<ArrayList<HbaseToHiveSchema.Register>>() {
            }.getType();
            return new Gson().fromJson(br, type);
        } catch (Exception e) {
            e.printStackTrace();
            return Collections.emptyList();
        }
    }
}
