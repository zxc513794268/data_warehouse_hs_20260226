import os

filename='test.csv'
keyword='++++++++++=========='
str='\n**777777777777777777777777777777777777777*****'
file = open(filename,'r')
content = file.read()
post = content.find(keyword)
print(post)
if post != -1:
    content = content[:post+len(keyword)]+str+content[post+len(keyword):]
    file = open(filename,'w')
    file.write(content)
file.close()
