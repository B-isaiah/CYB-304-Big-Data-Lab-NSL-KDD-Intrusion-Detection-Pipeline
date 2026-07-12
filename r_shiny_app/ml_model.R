library(randomForest)
library(caret)

train <- read.csv("/data/processed/train_nslkdd.csv",
  stringsAsFactors = FALSE, nrows = 30000)

test <- read.csv("/data/processed/test_nslkdd.csv",
  stringsAsFactors = FALSE)

train$is_attack <- as.factor(train$is_attack)
test$is_attack <- as.factor(test$is_attack)

set.seed(42)

features <- c("duration", "src_bytes", "dst_bytes", "wrong_fragment",
  "urgent", "hot", "num_failed_logins", "logged_in", "num_compromised",
  "root_shell", "su_attempted", "num_root", "num_file_creations",
  "num_shells", "num_access_files", "is_host_login", "is_guest_login",
  "count", "srv_count", "serror_rate", "srv_serror_rate",
  "rerror_rate", "srv_rerror_rate", "same_srv_rate", "diff_srv_rate",
  "srv_diff_host_rate", "dst_host_count", "dst_host_srv_count",
  "dst_host_same_srv_rate", "dst_host_diff_srv_rate",
  "dst_host_same_src_port_rate", "dst_host_srv_diff_host_rate",
  "dst_host_serror_rate", "dst_host_srv_serror_rate",
  "dst_host_rerror_rate", "dst_host_srv_rerror_rate")

cat("\nTraining random forest model on", nrow(train), "samples...\n")
model <- randomForest(
  x = train[, features],
  y = train$is_attack,
  ntree = 100,
  mtry = 6,
  importance = TRUE
)

cat("\nModel trained. Evaluating on test set...\n")
predictions <- predict(model, test[, features])

cm <- confusionMatrix(predictions, test$is_attack, positive = "1")
cat("\n=== CONFUSION MATRIX ===\n")
print(cm$table)

tp <- cm$table["1", "1"]
fp <- cm$table["1", "0"]
fn <- cm$table["0", "1"]
tn <- cm$table["0", "0"]

accuracy <- (tp + tn) / sum(cm$table)
precision <- tp / (tp + fp)
recall <- tp / (tp + fn)
f1 <- 2 * precision * recall / (precision + recall)

cat("\n=== PERFORMANCE METRICS ===\n")
cat("Accuracy :", round(accuracy, 4), "\n")
cat("Precision:", round(precision, 4), "\n")
cat("Recall   :", round(recall, 4), "\n")
cat("F1 Score :", round(f1, 4), "\n")

cat("\n=== FEATURE IMPORTANCE (Top 10) ===\n")
imp <- importance(model)
imp_df <- data.frame(
  feature = rownames(imp),
  importance = imp[, "MeanDecreaseGini"]
)
imp_df <- imp_df[order(imp_df$importance, decreasing = TRUE), ]
print(head(imp_df, 10))

saveRDS(model, "/data/processed/rf_model.rds")
cat("\nModel saved to /data/processed/rf_model.rds\n")
