package com.fulan.ads.test;

import java.io.BufferedWriter;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

public class Test_排列组合 {
	public static void main(String[] args) {  
        arrangementSelect(new String[] {  
                "1", "2", "3", "4"  
        }, 2);  
        combinationSelect(new String[] {  
                "1", "2", "3", "4", "5"  
        }, 3);  
    }  
	//@Test
	public void test_组合(){
		arrangementSelect(new String[] {  
                "1", "2", "3", "4", "5"  
        },5);  
	}
	//@Test
	public void test_组合2(){
		arrangementSelect(new String[] {  
                "a:汇总加1", "a:明细加1", "a:判断明细是否为=1", 
                "b:汇总加1", "b:明细加1","b:判断明细是否=1",
                "c:汇总减1", "c:明细减1","c:判断明细是否=0",
                "d:汇总减1", "d:明细减1","d:判断明细是否=0",
                
        },12);  
	}
	//@Test
	public void test_组合3(){
		arrangementSelect(new String[] {  
                "a:汇总加1", "a:明细加1", "a:判断明细是否为=1", 
                "b:汇总加1", "b:明细加1","b:判断明细是否=1",
                "c:汇总减1", "c:明细减1","c:判断明细是否=0"
                
        },9);  
	}
    /** 
     * 排列选择（从列表中选择n个排列） 
     * @param dataList 待选列表 
     * @param n 选择个数 
     */  
    public static void arrangementSelect(String[] dataList, int n) {  
        System.out.println(String.format("A(%d, %d) = %d", dataList.length, n, arrangement(dataList.length, n)));  
        arrangementSelect(dataList, new String[n], 0);  
    }  
//    public static void main(String[] args) {   
//        System.out.println("start");   
//        method1("c:/test.txt", "追加到文件的末尾");   
//        System.out.println("end");   
//    }     
    /** 
     * 排列选择 
     * @param dataList 待选列表 
     * @param resultList 前面（resultIndex-1）个的排列结果 
     * @param resultIndex 选择索引，从0开始 
     */  
    private static void arrangementSelect(String[] dataList, String[] resultList, int resultIndex) {  
        int resultLen = resultList.length;  
        if (resultIndex >= resultLen) { // 全部选择完时，输出排列结果
        	List list=Arrays.asList(resultList);
    		int a1=list.indexOf("a:汇总加1");
    		int a2=list.indexOf("a:明细加1");
    		int a3=list.indexOf("a:判断明细是否为=1");
    		boolean flag_a=true;
    		if(a2<a1||a3<a2||a3<a1){
    			flag_a=false;
    		}
    		
    		int b1=list.indexOf("b:汇总加1");
    		int b2=list.indexOf("b:明细加1");
    		int b3=list.indexOf("b:判断明细是否=1");
    		boolean flag_b=true;
    		if(b2<b1||b3<b2||b3<b1){
    			flag_b=false;
    		}
    		
    		int c1=list.indexOf("c:汇总减1");
    		int c2=list.indexOf("c:明细减1");
    		int c3=list.indexOf("c:判断明细是否=0");
    		boolean flag_c=true;
    		if(c2<c1||c3<c2||c3<c1){
    			flag_c=false;
    		}
    		
    		int d1=list.indexOf("d:汇总减1");
    		int d2=list.indexOf("d:明细减1");
    		int d3=list.indexOf("d:判断明细是否=0");
    		boolean flag_d=true;
    		if(d2<d1||d3<d2||d3<d1){
    			flag_d=false;
    		}
    		if(flag_a&&flag_b&&flag_c&&flag_d){
    			System.out.println(list);
    			method1("c:/test20201111.txt", list.toString());   
    		}
            return;  
        }  
  
        // 递归选择下一个  
        for (int i = 0; i < dataList.length; i++) {  
            // 判断待选项是否存在于排列结果中  
            boolean exists = false;  
            for (int j = 0; j < resultIndex; j++) {  
                if (dataList[i].equals(resultList[j])) {  
                    exists = true;  
                    break;  
                }  
            }  
            if (!exists) { // 排列结果不存在该项，才可选择  
                resultList[resultIndex] = dataList[i];  
                arrangementSelect(dataList, resultList, resultIndex + 1);  
            }  
        }  
    }  
  
    /** 
     * 组合选择（从列表中选择n个组合） 
     * @param dataList 待选列表 
     * @param n 选择个数 
     */  
    public static void combinationSelect(String[] dataList, int n) {  
        System.out.println(String.format("C(%d, %d) = %d", dataList.length, n, combination(dataList.length, n)));  
        combinationSelect(dataList, 0, new String[n], 0);  
    }  
  
    /** 
     * 组合选择 
     * @param dataList 待选列表 
     * @param dataIndex 待选开始索引 
     * @param resultList 前面（resultIndex-1）个的组合结果 
     * @param resultIndex 选择索引，从0开始 
     */  
    private static void combinationSelect(String[] dataList, int dataIndex, String[] resultList, int resultIndex) {  
        int resultLen = resultList.length;  
        int resultCount = resultIndex + 1;  
        if (resultCount > resultLen) { // 全部选择完时，输出组合结果  
            System.out.println(Arrays.asList(resultList));  
            return;  
        }  
  
        // 递归选择下一个  
        for (int i = dataIndex; i < dataList.length + resultCount - resultLen; i++) {  
            resultList[resultIndex] = dataList[i];  
            combinationSelect(dataList, i + 1, resultList, resultIndex + 1);  
        }  
    }  
  
    /** 
     * 计算阶乘数，即n! = n * (n-1) * ... * 2 * 1 
     * @param n 
     * @return 
     */  
    public static long factorial(int n) {  
        return (n > 1) ? n * factorial(n - 1) : 1;  
    }  
  
    /** 
     * 计算排列数，即A(n, m) = n!/(n-m)! 
     * @param n 
     * @param m 
     * @return 
     */  
    public static long arrangement(int n, int m) {  
        return (n >= m) ? factorial(n) / factorial(n - m) : 0;  
    }  
  
    /** 
     * 计算组合数，即C(n, m) = n!/((n-m)! * m!) 
     * @param n 
     * @param m 
     * @return 
     */  
    public static long combination(int n, int m) {  
        return (n >= m) ? factorial(n) / factorial(n - m) / factorial(m) : 0;  
    }  
    
    public static void method1(String file, String conent) {   
        BufferedWriter out = null;   
        try {   
             out = new BufferedWriter(new OutputStreamWriter(   
                      new FileOutputStream(file, true)));   
                     out.write(conent);   
            } catch (Exception e) {   
                e.printStackTrace();   
            } finally {   
                try {   
                    out.close();   
                } catch (IOException e) {   
                    e.printStackTrace();   
                }   
            }   
        }   
      /** 
         * 追加文件：使用FileWriter 
         *   
         * @param fileName 
         * @param content 
         */  
        public static void method2(String fileName, String content) {   
            try {   
                // 打开一个写文件器，构造函数中的第二个参数true表示以追加形式写文件   
                FileWriter writer = new FileWriter(fileName, true);   
                writer.write(content);   
                writer.close();   
            } catch (IOException e) {   
                e.printStackTrace();   
            }   
        }   
      
        /** 
         * 追加文件：使用RandomAccessFile 
         *   
         * @param fileName 
         *            文件名 
         * @param content 
         *            追加的内容 
         */  
        public static void method3(String fileName, String content) {   
            try {   
                // 打开一个随机访问文件流，按读写方式   
                RandomAccessFile randomFile = new RandomAccessFile(fileName, "rw");   
                // 文件长度，字节数   
                long fileLength = randomFile.length();   
                // 将写文件指针移到文件尾。   
                randomFile.seek(fileLength);   
                randomFile.writeBytes(content);   
                randomFile.close();   
            } catch (IOException e) {   
                e.printStackTrace();   
            }   
        }   
      
        
}
