library(tidyverse)
library(readr)

data_raw_rating<- read_csv(file.choose())
data_raw_rating

data_raw_user<- read_csv(file.choose())
data_raw_user

cleaned_rating_35M_data<- data_raw_rating %>%
  mutate(
    user_id = as.integer(user_id),
    my_score = as.integer(my_score)
  ) %>% filter(my_score > 0 ,
               !is.na(user_id),
               !is.na(username)
               ) %>% distinct(user_id,username,gender,genre) 
cleaned_rating_35M_data  

cleaned_user_109M_data<- data_raw_user %>%
  mutate(
    user_id = as.integer(user_id),
    rating = as.integer(rating)
  ) %>% filter(rating > 0 ,
               !is.na(user_id),
               !is.na(rating)
               ) %>% distinct() %>% group_by(user_id) %>%
  summarise(
    Avg_Rating_109M = mean(rating,na.rm=TRUE),
    Total_Rating_109M = n(),
    .groups = 'drop'
  ) %>% arrange(desc(Total_Rating_109M))

cleaned_user_109M_data

final_joined_144M_data <- cleaned_user_109M_data %>%
  inner_join(cleaned_rating_35M_data, by = 'user_id') %>%
  select(user_id,Avg_Rating_109M,Total_Rating_109M) %>%
  distinct() %>% arrange(desc(Total_Rating_109M))
final_joined_144M_data

glimpse(final_joined_144M_data)

write.csv(final_joined_144M_data,
          'Animelist_144M_relational_join_data.csv',
          row.names = FALSE)
getwd()
