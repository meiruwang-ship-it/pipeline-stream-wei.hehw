package com.shopee.map.utils;
import java.util.Arrays;
import java.util.Stack;
import java.util.ArrayList;
import java.util.List;


public final class ProcessPoi{
    private static final String[] lefts = {"(", "[", "{"};
    private static final String[] rights = {")", "]", "}"};

    public static String processPoi(String text){

        String result = removeUnmatched(text, lefts, rights);
        String result2 = evaluate(result, 2);
        return result2.trim();
    }

    private static String evaluate(String poi, int minLen) {
        poi = deleteDuplicate(poi, minLen);
        poi = deleteContainComponents(poi);
        return poi;
    }

    private static String deleteDuplicate(String text, int minLen) {
        try {
            String punctuation = "\"!#$%&'()*+,-./:;<=>?@[\\]^_`{|}~";
            String text_ = text.replace(" ", "");
            for (int i = 0; i < punctuation.length(); i++) {
                text_ = text_.replace(String.valueOf(punctuation.charAt(i)), "");
            }
            String[] comps = text.split(" ");
            int maxSingleTextLen = 0;
            for (int i = minLen; i < comps.length - minLen + 1; i++) {
                String curSingleText = String.join("", Arrays.copyOfRange(comps, 0, i)).replace(" ", "");
                for (int j = 0; j < punctuation.length(); j++) {
                    curSingleText = curSingleText.replace(String.valueOf(punctuation.charAt(j)), "");
                }
                if (text_.replace(curSingleText, "").equals("")) {
                    if (i > maxSingleTextLen) {
                        maxSingleTextLen = i;
                    }
                }
            }
            if (maxSingleTextLen > 0) {
                while (true) {
                    if (punctuation.contains(comps[maxSingleTextLen - 1])) {
                        maxSingleTextLen--;
                    } else {
                        break;
                    }
                }
                String punctuationPattern = "\\p{Punct}+"; // 匹配一个或多个标点符号的正则表达式
                return String.join(" ", Arrays.copyOfRange(comps, 0, maxSingleTextLen)).replaceAll("^" + punctuationPattern + "|" + punctuationPattern + "$", "");
            } else {
                return text;
            }
        } catch (Exception e) {
            return text;
        }
    }

    private static String deleteContainComponents(String text) {
        try {
            String[] comps = text.split(",");
            if (comps.length > 1) {
                if (comps[0].trim().length() > 1 && String.join(",", Arrays.copyOfRange(comps, 1, comps.length)).toLowerCase().contains(comps[0].trim().toLowerCase())) {
                    return String.join(",", Arrays.copyOfRange(comps, 1, comps.length));
                } else if (comps[comps.length - 1].trim().length() > 1 && String.join(",", Arrays.copyOfRange(comps, 0, comps.length - 1)).toLowerCase().contains(comps[comps.length - 1].trim().toLowerCase())) {
                    return String.join(",", Arrays.copyOfRange(comps, 0, comps.length - 1));
                }
            }
            return text;
        } catch (Exception e) {
            return text;
        }
    }

    private static String removeUnmatched(String text, String[] lefts, String[] rights) {
        if (lefts.length != rights.length) {
            return text;
        }
        for (int i = 0; i < lefts.length; i++) {
            text = removeUnmatchedParenthesesQuotes(text, lefts[i], rights[i]);
        }
        return text;
    }

    private static String removeUnmatchedParenthesesQuotes(String text, String left, String right) {
        try {
            Stack<Character> stack = new Stack<>();
            List<Integer> indexes = new ArrayList<>();
            boolean flag = false;

            // Convert the text to char array for easier processing
            char[] chars = text.toCharArray();

            for (int i = 0; i < chars.length; i++) {
                char ch = chars[i];
                if (ch == left.charAt(0)) {
                    stack.push(ch);
                    indexes.add(i);
                } else if (ch == right.charAt(0)) {
                    indexes.add(i);
                    if (stack.isEmpty()) {
                        flag = true;
                    } else {
                        indexes.remove(indexes.size() - 1);
                        indexes.remove(indexes.size() - 1);
                        stack.pop();
                    }
                }
            }

            if (left.equals("\"") || left.equals("'")) {
                if (stack.size() % 2 > 0) {
                    flag = true;
                }
            } else if (stack.size() > 0) {
                flag = true;
            }

            if (flag) {
                StringBuilder result = new StringBuilder();
                for (int i = 0; i < chars.length; i++) {
                    if (indexes.contains(i)) {
                        if ("([{".indexOf(chars[i]) != -1) {
                            result.append(',');
                        } else {
                            result.append(' ');
                        }
                    } else {
                        result.append(chars[i]);
                    }
                }
                return result.toString().replaceAll("  ", " ").trim().replaceAll("^[ \"';]+|[ \"';]+$", "");
            }
            return text;

        } catch (Exception e) {
            return null;
        }
    }


}