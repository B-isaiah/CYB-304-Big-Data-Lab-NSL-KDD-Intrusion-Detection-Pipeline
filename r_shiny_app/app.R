library(shiny)
library(randomForest)
library(ggplot2)

model <- readRDS("/data/processed/rf_model.rds")
train <- read.csv("/data/processed/train_nslkdd.csv", stringsAsFactors = FALSE, nrows = 30000)
test <- read.csv("/data/processed/test_nslkdd.csv", stringsAsFactors = FALSE)

train$is_attack <- as.factor(train$is_attack)
test$is_attack <- as.factor(test$is_attack)

predictions <- predict(model, test[, c("duration", "src_bytes", "dst_bytes",
  "wrong_fragment", "urgent", "hot", "num_failed_logins", "logged_in",
  "num_compromised", "root_shell", "su_attempted", "num_root",
  "num_file_creations", "num_shells", "num_access_files", "is_host_login",
  "is_guest_login", "count", "srv_count", "serror_rate", "srv_serror_rate",
  "rerror_rate", "srv_rerror_rate", "same_srv_rate", "diff_srv_rate",
  "srv_diff_host_rate", "dst_host_count", "dst_host_srv_count",
  "dst_host_same_srv_rate", "dst_host_diff_srv_rate",
  "dst_host_same_src_port_rate", "dst_host_srv_diff_host_rate",
  "dst_host_serror_rate", "dst_host_srv_serror_rate",
  "dst_host_rerror_rate", "dst_host_srv_rerror_rate")])

test$predicted <- predictions
test$correct <- ifelse(test$predicted == test$is_attack, "Correct", "Wrong")

train$label_bin <- ifelse(train$is_attack == 1, "Attack", "Normal")
test$label_bin <- ifelse(test$is_attack == 1, "Attack", "Normal")
test$pred_bin <- ifelse(test$predicted == 1, "Attack", "Normal")

ui <- fluidPage(
  titlePanel("NSL-KDD Intrusion Detection — Classification Results"),
  sidebarLayout(
    sidebarPanel(
      h4("Model Summary"),
      verbatimTextOutput("modelSummary"),
      h4("Performance Metrics"),
      verbatimTextOutput("metrics"),
      width = 4
    ),
    mainPanel(
      tabsetPanel(
        tabPanel("Confusion Matrix", plotOutput("confMatPlot")),
        tabPanel("Feature Importance", plotOutput("featureImp")),
        tabPanel("Predictions", 
          h4("Sample Predictions (Test Set)"),
          tableOutput("predTable")),
        tabPanel("Label Distribution",
          h4("Training Set: Normal vs Attack"),
          plotOutput("distPlot"))
      )
    )
  )
)

server <- function(input, output) {
  output$modelSummary <- renderPrint({
    cat("Random Forest Classifier\n")
    cat("Trees:", model$ntree, "\n")
    cat("Features:", ncol(model$importance), "\n")
    cat("Train samples:", length(model$y), "\n")
    cat("Test samples:", nrow(test), "\n")
    cat("OOB error rate:", round(tail(model$err.rate[, "OOB"], 1) * 100, 1), "%\n")
  })

  output$metrics <- renderPrint({
    cm <- table(Predicted = predictions, Actual = test$is_attack)
    tp <- cm["1", "1"]; fp <- cm["1", "0"]
    fn <- cm["0", "1"]; tn <- cm["0", "0"]
    acc <- (tp + tn) / sum(cm)
    prec <- tp / (tp + fp)
    rec <- tp / (tp + fn)
    f1 <- 2 * prec * rec / (prec + rec)
    cat("Accuracy :", round(acc, 4), "\n")
    cat("Precision:", round(prec, 4), "\n")
    cat("Recall   :", round(rec, 4), "\n")
    cat("F1 Score :", round(f1, 4), "\n")
  })

  output$confMatPlot <- renderPlot({
    cm <- as.data.frame(table(Predicted = predictions, Actual = test$is_attack))
    ggplot(cm, aes(x = Actual, y = Predicted, fill = Freq)) +
      geom_tile() +
      geom_text(aes(label = Freq), size = 6) +
      scale_fill_gradient(low = "white", high = "steelblue") +
      labs(title = "Confusion Matrix (Test Set)", x = "Actual", y = "Predicted") +
      theme_minimal(base_size = 14)
  })

  output$featureImp <- renderPlot({
    imp <- importance(model)
    imp_df <- data.frame(
      feature = rownames(imp),
      importance = imp[, "MeanDecreaseGini"]
    )
    imp_df <- head(imp_df[order(imp_df$importance, decreasing = TRUE), ], 15)
    imp_df$feature <- factor(imp_df$feature, levels = rev(imp_df$feature))
    ggplot(imp_df, aes(x = feature, y = importance)) +
      geom_bar(stat = "identity", fill = "coral") +
      coord_flip() +
      labs(title = "Top 15 Feature Importances (MeanDecreaseGini)",
           x = NULL, y = "Importance") +
      theme_minimal(base_size = 12)
  })

  output$predTable <- renderTable({
    head(test[, c("label", "label_bin", "pred_bin", "correct")], 20)
  })

  output$distPlot <- renderPlot({
    dist_df <- as.data.frame(table(train$label_bin))
    names(dist_df) <- c("Class", "Count")
    ggplot(dist_df, aes(x = Class, y = Count, fill = Class)) +
      geom_bar(stat = "identity") +
      labs(title = "Class Distribution (Training Set)", x = NULL, y = "Count") +
      theme_minimal(base_size = 14) +
      theme(legend.position = "none")
  })
}

shinyApp(ui = ui, server = server)
